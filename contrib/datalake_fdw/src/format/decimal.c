/*-------------------------------------------------------------------------
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 * decimal.c
 *	  Between PostgreSQL's numeric and the decimal a data file stores.
 *
 * Both directions work on the digits themselves -- a numeric is base-10000
 * digits and a weight -- rather than going through text, which would cost a
 * formatting and a parse per value on the hottest path either way.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/format/decimal.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "utils/numeric.h"

#include "format/decimal.h"

/* PostgreSQL keeps these to numeric.c; the encoding is the catalog's. */
#define DL_NUMERIC_TYPMOD_PRECISION(typmod) \
	((((typmod) - VARHDRSZ) >> 16) & 0xffff)
#define DL_NUMERIC_TYPMOD_SCALE(typmod) \
	(((((typmod) - VARHDRSZ) & 0x7ff) ^ 1024) - 1024)

bool
dl_decimal_typmod(int32 typmod, int *precision, int *scale)
{
	int			p;
	int			s;

	*precision = 0;
	*scale = 0;

#ifndef HAVE_INT128
	return false;
#endif

	if (typmod < (int32) VARHDRSZ)
		return false;

	p = DL_NUMERIC_TYPMOD_PRECISION(typmod);
	s = DL_NUMERIC_TYPMOD_SCALE(typmod);

	/*
	 * PostgreSQL also allows a negative scale, numeric(5,-2), and one larger
	 * than the precision, numeric(2,5).  Iceberg has neither, and a reader
	 * given one would either refuse the file or misplace the point.
	 */
	if (p < 1 || p > DL_DECIMAL_MAX_PRECISION || s < 0 || s > p)
		return false;

	*precision = p;
	*scale = s;
	return true;
}

#ifdef HAVE_INT128

/* 10^0 .. 10^38, the last being the largest that fits. */
static int128
dl_pow10(int exponent)
{
	static int128 powers[DL_DECIMAL_MAX_PRECISION + 1];
	static bool ready = false;

	Assert(exponent >= 0 && exponent <= DL_DECIMAL_MAX_PRECISION);

	if (!ready)
	{
		powers[0] = 1;
		for (int i = 1; i <= DL_DECIMAL_MAX_PRECISION; i++)
			powers[i] = powers[i - 1] * 10;
		ready = true;
	}
	return powers[exponent];
}

static void
dl_decimal_overflow(int precision, int scale)
{
	ereport(ERROR,
			(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
			 errmsg("numeric field overflow"),
			 errdetail("A data file's decimal(%d,%d) holds less than 10^%d.",
					   precision, scale, precision - scale)));
}

void
dl_decimal_from_numeric(Datum value, int32 typmod, DlDecimal128 *out)
{
	Numeric		num = DatumGetNumeric(value);
	NumericVar	var;
	int			precision;
	int			scale;
	int128		acc = 0;

	if (!dl_decimal_typmod(typmod, &precision, &scale))
		elog(ERROR, "numeric typmod %d has no decimal type", typmod);

	/*
	 * PostgreSQL lets a numeric(P,S) column hold NaN; a decimal has no bit
	 * pattern for it, and writing zero or null instead would change the data
	 * without saying so.  numeric(P,S) refuses the infinities itself, but a
	 * caller handing one over is told the same thing.
	 */
	if (numeric_is_nan(num) || numeric_is_inf(num))
		ereport(ERROR,
				(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
				 errmsg("cannot store %s in a lake table",
						numeric_is_nan(num) ? "NaN" : "an infinite numeric"),
				 errdetail("A data file's decimal has no value for it.")));

	init_var_from_num(num, &var);

	/*
	 * Digit i stands for digits[i] * 10000^(weight - i); at the column's scale
	 * that is digits[i] * 10^((weight - i) * 4 + scale).  Each term is added
	 * where it belongs instead of shifting the sum along by 10000 at a time,
	 * which would carry a value of 38 digits through 41 and out of 128 bits.
	 */
	for (int i = 0; i < var.ndigits; i++)
	{
		int			exponent = (var.weight - i) * DEC_DIGITS + scale;
		int128		digit = var.digits[i];
		int128		term;

		if (digit == 0)
			continue;

		if (exponent < 0)
		{
			/*
			 * Places past the column's scale.  The typmod rounded them away
			 * before the value got here, so they are zero; anything else is a
			 * value that never went through the column's type.
			 */
			if (exponent <= -DEC_DIGITS || digit % dl_pow10(-exponent) != 0)
				elog(ERROR, "numeric value has more than %d digits after the decimal point",
					 scale);
			digit /= dl_pow10(-exponent);
			exponent = 0;
		}

		if (exponent > precision ||
			__builtin_mul_overflow(digit, dl_pow10(exponent), &term) ||
			__builtin_add_overflow(acc, term, &acc))
			dl_decimal_overflow(precision, scale);
	}

	if (acc >= dl_pow10(precision))
		dl_decimal_overflow(precision, scale);

	if (var.sign == NUMERIC_NEG)
		acc = -acc;

	out->low = (uint64) acc;
	out->high = (int64) (acc >> 64);
}

DlErrCode
dl_decimal_to_numeric(const DlDecimal128 *unscaled, int32 typmod, Datum *out)
{
	int			precision;
	int			scale;
	int128		value;
	uint128		magnitude;
	char		decimal[DL_DECIMAL_MAX_PRECISION + 1];
	int			ndecimal = 0;
	char		padded[DL_DECIMAL_MAX_PRECISION + 2 * DEC_DIGITS];
	int			npadded = 0;
	int			nint;
	int			lead;
	NumericDigit digits[(sizeof(padded) + DEC_DIGITS - 1) / DEC_DIGITS];
	NumericVar	var;

	*out = (Datum) 0;

	if (!dl_decimal_typmod(typmod, &precision, &scale))
	{
		dl_error_set(DL_ERR_INTERNAL, "decode a decimal", NULL,
					 "the column's numeric type has no decimal type");
		return DL_ERR_INTERNAL;
	}

	value = (int128) (((uint128) (uint64) unscaled->high << 64) | unscaled->low);

	/*
	 * Iceberg lets a decimal column be widened, so a file may be older than the
	 * column's precision -- that only ever fits.  A value wider than the
	 * column was written by something that ignored the table's schema, and
	 * there is no faithful way to read it as a number the column can hold.
	 */
	if (value <= -dl_pow10(precision) || value >= dl_pow10(precision))
	{
		dl_error_set(DL_ERR_INVALID_OPTION, "decode a decimal", NULL,
					 "the file holds a decimal with more digits than the column's precision");
		return DL_ERR_INVALID_OPTION;
	}

	magnitude = value < 0 ? (uint128) -value : (uint128) value;

	/* The decimal digits, least significant first, then turned around. */
	do
	{
		decimal[ndecimal++] = (char) (magnitude % 10);
		magnitude /= 10;
	} while (magnitude != 0);

	/*
	 * Lined up on base-10000 digits around the point: zeros before the integer
	 * part to fill its first digit, the fraction to the full scale, and zeros
	 * after to fill its last.
	 */
	nint = ndecimal > scale ? ndecimal - scale : 0;
	lead = (DEC_DIGITS - nint % DEC_DIGITS) % DEC_DIGITS;
	for (int i = 0; i < lead; i++)
		padded[npadded++] = 0;
	for (int i = Max(ndecimal, scale) - 1; i >= 0; i--)
		padded[npadded++] = i < ndecimal ? decimal[i] : 0;
	while (npadded % DEC_DIGITS != 0)
		padded[npadded++] = 0;

	for (int i = 0; i < npadded / DEC_DIGITS; i++)
	{
		const char *d = padded + i * DEC_DIGITS;

		digits[i] = (NumericDigit) (d[0] * 1000 + d[1] * 100 + d[2] * 10 + d[3]);
	}

	var.ndigits = npadded / DEC_DIGITS;
	var.weight = (lead + nint) / DEC_DIGITS - 1;
	var.sign = value < 0 ? NUMERIC_NEG : NUMERIC_POS;
	var.dscale = scale;
	var.buf = digits;
	var.digits = digits;

	/* Strips the zeros at either end; nothing here can be out of its range. */
	*out = NumericGetDatum(make_numeric_result(&var));
	return DL_OK;
}

#else							/* !HAVE_INT128 */

/* dl_decimal_typmod() refuses every numeric, so neither is reached. */
void
dl_decimal_from_numeric(Datum value, int32 typmod, DlDecimal128 *out)
{
	elog(ERROR, "decimal columns need a 128-bit integer type");
}

DlErrCode
dl_decimal_to_numeric(const DlDecimal128 *unscaled, int32 typmod, Datum *out)
{
	dl_error_set(DL_ERR_NOT_SUPPORTED, "decode a decimal", NULL,
				 "decimal columns need a 128-bit integer type");
	return DL_ERR_NOT_SUPPORTED;
}

#endif							/* HAVE_INT128 */
