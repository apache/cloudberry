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
 * decimal.h
 *	  Between PostgreSQL's numeric and the decimal a data file stores.
 *
 * An Iceberg decimal(P,S) is an integer -- the value times 10^S, the
 * "unscaled" value -- of at most 38 digits, so it fits 128 bits; Arrow and
 * Parquet store it as that integer.  A numeric(P,S) column maps onto one
 * exactly when P is at most 38.  A numeric with no declared precision maps
 * onto none: its values may have any number of digits on either side of the
 * point, and there is no decimal type that holds all of them.
 *
 * postgres.h must be included before this header.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/format/decimal.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef DL_FORMAT_DECIMAL_H
#define DL_FORMAT_DECIMAL_H

#include "common/dl_err.h"

/* The most digits an Iceberg decimal, or an Arrow decimal128, has. */
#define DL_DECIMAL_MAX_PRECISION	38

/*
 * The unscaled value, as two halves: a type both C and C++ spell the same way,
 * which a 128-bit integer is not.  Two's complement across the pair.
 */
typedef struct DlDecimal128
{
	uint64		low;
	int64		high;
} DlDecimal128;

#ifdef __cplusplus
extern "C"
{
#endif

/*
 * The precision and scale a numeric typmod declares, and whether there is one
 * a decimal can take: false for a numeric with no declared precision, or one
 * above DL_DECIMAL_MAX_PRECISION, and on a platform without a 128-bit integer.
 */
extern bool dl_decimal_typmod(int32 typmod, int *precision, int *scale);

/*
 * A numeric value as the unscaled integer of the column's decimal(P,S).
 * Raises an error for what no decimal holds -- NaN, an infinity, a value with
 * more than P digits -- rather than store something else in its place.  The
 * column's typmod has already rounded what is inserted to S places, so a value
 * with more is a caller's bug, and an error too.
 */
extern void dl_decimal_from_numeric(Datum value, int32 typmod, DlDecimal128 *out);

/*
 * The other way: an unscaled integer at the column's scale as a numeric, in the
 * current memory context.  A value with more digits than the column's
 * precision -- a file written while the column was declared wider, or by
 * something that ignored the declaration -- is refused with an error code
 * rather than returned.
 */
extern DlErrCode dl_decimal_to_numeric(const DlDecimal128 *unscaled, int32 typmod,
									   Datum *out);

#ifdef __cplusplus
}
#endif

#endif							/* DL_FORMAT_DECIMAL_H */
