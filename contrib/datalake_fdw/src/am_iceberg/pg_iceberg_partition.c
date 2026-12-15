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
 * pg_iceberg_partition.c
 *	  Iceberg's hidden partitioning of lake tables.
 *
 * A table is partitioned by its partition_by option, written the way Iceberg
 * writes a spec: a list of columns and transforms of columns,
 *
 *     WITH (partition_by = 'region, day(event_time), bucket(16, user_id)')
 *
 * The table stays one table; the partitions are Iceberg's, which every reader
 * of the table can prune by.  The option is fixed when the table is created
 * -- a lake table's options cannot be altered -- so a table has one spec,
 * spec 0.
 *
 * The transforms are Iceberg's, computed here on every row written, and they
 * have to agree with every other engine's to the bit: a bucket is the
 * spec's 32-bit Murmur3 of the value's own byte form, a day is a day in UTC,
 * a truncated string keeps whole characters.  A partition value is handed to
 * the engine in Iceberg's single-value JSON for the field's result type.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/am_iceberg/pg_iceberg_partition.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include <ctype.h>
#include <limits.h>
#include <math.h>

#include "catalog/pg_type.h"
#include "common/shortest_dec.h"
#include "mb/pg_wchar.h"
#include "parser/scansup.h"
#include "utils/builtins.h"
#include "utils/date.h"
#include "utils/datetime.h"
#include "utils/json.h"
#include "utils/timestamp.h"
#include "utils/uuid.h"
#include "varatt.h"

#include "am_iceberg/pg_iceberg_partition.h"
#include "am_iceberg/pg_iceberg_schema.h"
#include "format/decimal.h"

/* Iceberg numbers a spec's fields from here. */
#define ICEBERG_FIRST_PARTITION_FIELD_ID	1000

/* From PostgreSQL's epoch, 2000-01-01, to Iceberg's, 1970-01-01. */
#define EPOCH_DELTA_DAYS	((int64) (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE))
#define EPOCH_DELTA_USECS	(EPOCH_DELTA_DAYS * USECS_PER_DAY)

/*
 * Maximum encoded bytes for each half of a "<field>=<value>" directory segment
 * (so the full segment is at most 201 bytes, safely under the 255-byte POSIX
 * filename limit even when every input byte is percent-escaped).
 */
#define PARTITION_PATH_PART_MAX		100

static const char *const transform_names[] = {
	[ICEBERG_IDENTITY] = "identity",
	[ICEBERG_YEAR] = "year",
	[ICEBERG_MONTH] = "month",
	[ICEBERG_DAY] = "day",
	[ICEBERG_HOUR] = "hour",
	[ICEBERG_BUCKET] = "bucket",
	[ICEBERG_TRUNCATE] = "truncate",
};

/* ------------------------------------------------------------------------
 * The option
 * ------------------------------------------------------------------------
 */

typedef struct Lexer
{
	const char *option;
	const char *p;
} Lexer;

static void
partition_by_error(const Lexer *lex, const char *detail)
{
	ereport(ERROR,
			(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
			 errmsg("invalid partition_by \"%s\"", lex->option),
			 errdetail("%s", detail),
			 errhint("Write columns and transforms of columns, separated by "
					 "commas: col, year(col), month(col), day(col), hour(col), "
					 "bucket(N, col), truncate(N, col).")));
}

/* Where the lexer is, for a message: "at \"...\"", or "at the end". */
static char *
where(const Lexer *lex)
{
	return *lex->p == '\0' ? pstrdup("at the end") : psprintf("at \"%s\"", lex->p);
}

static void
skip_space(Lexer *lex)
{
	while (*lex->p != '\0' && isspace((unsigned char) *lex->p))
		lex->p++;
}

static bool
accept(Lexer *lex, char c)
{
	skip_space(lex);
	if (*lex->p != c)
		return false;
	lex->p++;
	return true;
}

static void
expect(Lexer *lex, char c)
{
	if (!accept(lex, c))
		partition_by_error(lex, psprintf("Expected \"%c\" %s.", c, where(lex)));
}

/* A name, folded to lower case unless it is quoted, as SQL folds one; NULL if none. */
static char *
identifier(Lexer *lex)
{
	StringInfoData name;

	skip_space(lex);
	initStringInfo(&name);
	if (*lex->p == '"')
	{
		lex->p++;
		for (;;)
		{
			if (*lex->p == '\0')
				partition_by_error(lex, "A quoted name is not closed.");
			if (*lex->p == '"')
			{
				if (lex->p[1] != '"')
					break;
				lex->p++;
			}
			appendStringInfoChar(&name, *lex->p++);
		}
		lex->p++;
		if (name.len == 0)
			partition_by_error(lex, "A quoted name is empty.");
		return name.data;
	}
	if (!(isalpha((unsigned char) *lex->p) || *lex->p == '_' ||
		  IS_HIGHBIT_SET(*lex->p)))
		return NULL;
	while (isalnum((unsigned char) *lex->p) || *lex->p == '_' || *lex->p == '$' ||
		   IS_HIGHBIT_SET(*lex->p))
		appendStringInfoChar(&name, *lex->p++);
	return downcase_identifier(name.data, name.len, false, false);
}

static int
positive_integer(Lexer *lex)
{
	long		value;
	char	   *end;

	skip_space(lex);
	if (!isdigit((unsigned char) *lex->p))
		partition_by_error(lex, psprintf("Expected a number %s.", where(lex)));
	errno = 0;
	value = strtol(lex->p, &end, 10);
	if (errno != 0 || value < 1 || value > INT_MAX)
		partition_by_error(lex, "The number of buckets, or the width, has to be from 1 to 2147483647.");
	lex->p = end;
	return (int) value;
}

static bool
transform_takes(IcebergTransform transform, Oid typid)
{
	switch (transform)
	{
		case ICEBERG_IDENTITY:
			return typid == BOOLOID || typid == INT2OID || typid == INT4OID ||
				typid == INT8OID || typid == FLOAT4OID || typid == FLOAT8OID ||
				typid == NUMERICOID || typid == TEXTOID || typid == VARCHAROID ||
				typid == BYTEAOID || typid == UUIDOID || typid == DATEOID ||
				typid == TIMEOID || typid == TIMESTAMPOID || typid == TIMESTAMPTZOID;
		case ICEBERG_YEAR:
		case ICEBERG_MONTH:
		case ICEBERG_DAY:
			return typid == DATEOID || typid == TIMESTAMPOID || typid == TIMESTAMPTZOID;
		case ICEBERG_HOUR:
			return typid == TIMESTAMPOID || typid == TIMESTAMPTZOID;
		case ICEBERG_BUCKET:
			return typid == INT2OID || typid == INT4OID || typid == INT8OID ||
				typid == NUMERICOID || typid == TEXTOID || typid == VARCHAROID ||
				typid == BYTEAOID || typid == UUIDOID || typid == DATEOID ||
				typid == TIMEOID || typid == TIMESTAMPOID || typid == TIMESTAMPTZOID;
		case ICEBERG_TRUNCATE:
			return typid == INT2OID || typid == INT4OID || typid == INT8OID ||
				typid == NUMERICOID || typid == TEXTOID || typid == VARCHAROID ||
				typid == BYTEAOID;
	}
	return false;
}

/*
 * The widest truncate of an Iceberg int that every engine computes alike.
 * The transform is v - (((v % W) + W) % W), and Java's Iceberg evaluates it
 * in the column's own type, wrapping on overflow.  v % W lies strictly
 * between -W and W, so (v % W) + W is at most 2W - 1, which a 32-bit int
 * holds while W <= 2^30; past that it wraps for some values, and an engine
 * that computes the remainder exactly then puts the row in another
 * partition.  The same bound for a long is 2^62, and a width is itself an
 * int, so a long column's width never reaches it.  A smallint column is an
 * Iceberg int.
 */
#define TRUNCATE_INT_MAX_WIDTH	(1 << 30)

static bool
truncate_width_wraps(IcebergTransform transform, int param, Oid typid)
{
	return transform == ICEBERG_TRUNCATE &&
		(typid == INT2OID || typid == INT4OID) &&
		param > TRUNCATE_INT_MAX_WIDTH;
}

static bool
is_time_transform(IcebergTransform transform)
{
	return transform == ICEBERG_YEAR || transform == ICEBERG_MONTH ||
		transform == ICEBERG_DAY || transform == ICEBERG_HOUR;
}

/* Iceberg's name for a partition field: the column's, with the transform's after it. */
static char *
field_name(IcebergTransform transform, const char *column)
{
	switch (transform)
	{
		case ICEBERG_IDENTITY:
			return pstrdup(column);
		case ICEBERG_BUCKET:
			return psprintf("%s_bucket", column);
		case ICEBERG_TRUNCATE:
			return psprintf("%s_trunc", column);
		default:
			return psprintf("%s_%s", column, transform_names[transform]);
	}
}

IcebergPartitionSpec *
pg_iceberg_partition_spec(const char *partition_by, TupleDesc tupdesc)
{
	IcebergPartitionSpec *spec;
	int32	   *ids;
	Lexer		lex;
	int			cap = 4;

	if (partition_by == NULL)
		return NULL;
	lex.option = partition_by;
	lex.p = partition_by;
	skip_space(&lex);
	if (*lex.p == '\0')
		return NULL;

	ids = pg_iceberg_field_ids(tupdesc);
	spec = palloc0(sizeof(IcebergPartitionSpec));
	spec->fields = palloc0(cap * sizeof(IcebergPartitionField));

	do
	{
		IcebergPartitionField field = {0};
		char	   *word = identifier(&lex);
		char	   *column = word;
		Form_pg_attribute attr = NULL;
		int			i;

		if (word == NULL)
			partition_by_error(&lex, psprintf("Expected a column or a transform %s.",
											  where(&lex)));

		field.transform = ICEBERG_IDENTITY;
		if (accept(&lex, '('))
		{
			for (i = ICEBERG_YEAR; i <= ICEBERG_TRUNCATE; i++)
			{
				if (strcmp(word, transform_names[i]) == 0)
					field.transform = (IcebergTransform) i;
			}
			if (field.transform == ICEBERG_IDENTITY)
				partition_by_error(&lex, psprintf("\"%s\" is not a transform.", word));
			if (field.transform == ICEBERG_BUCKET || field.transform == ICEBERG_TRUNCATE)
			{
				field.param = positive_integer(&lex);
				expect(&lex, ',');
			}
			column = identifier(&lex);
			if (column == NULL)
				partition_by_error(&lex, psprintf("Expected a column %s.", where(&lex)));
			expect(&lex, ')');
		}

		for (i = 0; i < tupdesc->natts; i++)
		{
			Form_pg_attribute a = TupleDescAttr(tupdesc, i);

			if (!a->attisdropped && strcmp(NameStr(a->attname), column) == 0)
			{
				attr = a;
				field.attno = i;
			}
		}
		if (attr == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_UNDEFINED_COLUMN),
					 errmsg("invalid partition_by \"%s\"", partition_by),
					 errdetail("The table has no column \"%s\".", column)));
		if (!transform_takes(field.transform, attr->atttypid))
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("invalid partition_by \"%s\"", partition_by),
					 errdetail("Column \"%s\" is of type %s, which %s cannot partition by.",
							   column, format_type_be(attr->atttypid),
							   field.transform == ICEBERG_IDENTITY ? "a column" :
							   transform_names[field.transform])));
		if (truncate_width_wraps(field.transform, field.param, attr->atttypid))
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("invalid partition_by \"%s\"", partition_by),
					 errdetail("A truncate of integer column \"%s\" takes a width of at most %d.",
							   column, TRUNCATE_INT_MAX_WIDTH)));

		/*
		 * Iceberg refuses a spec that partitions a column the same way twice,
		 * and one with two time transforms of one column, of which one would
		 * always decide the other.
		 */
		for (i = 0; i < spec->nfields; i++)
		{
			IcebergPartitionField *other = &spec->fields[i];

			if (other->attno == field.attno &&
				(is_time_transform(other->transform) && is_time_transform(field.transform)
				 ? true
				 : other->transform == field.transform && other->param == field.param))
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						 errmsg("invalid partition_by \"%s\"", partition_by),
						 errdetail("Column \"%s\" is partitioned twice the same way, or by two "
								   "time transforms.", column)));
		}

		field.source_id = ids[field.attno];
		field.field_id = ICEBERG_FIRST_PARTITION_FIELD_ID + spec->nfields;
		field.name = field_name(field.transform, column);

		/*
		 * A field's name has to be its own: not another field's, and not a
		 * column's unless it is that column's identity.
		 */
		for (i = 0; i < spec->nfields; i++)
		{
			if (strcmp(spec->fields[i].name, field.name) == 0)
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						 errmsg("invalid partition_by \"%s\"", partition_by),
						 errdetail("Two partition fields would both be named \"%s\".",
								   field.name)));
		}
		if (field.transform != ICEBERG_IDENTITY)
		{
			for (i = 0; i < tupdesc->natts; i++)
			{
				Form_pg_attribute a = TupleDescAttr(tupdesc, i);

				if (!a->attisdropped && strcmp(NameStr(a->attname), field.name) == 0)
					ereport(ERROR,
							(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							 errmsg("invalid partition_by \"%s\"", partition_by),
							 errdetail("The partition field \"%s\" would have the name of a column.",
									   field.name)));
			}
		}

		if (spec->nfields == cap)
		{
			cap *= 2;
			spec->fields = repalloc(spec->fields, cap * sizeof(IcebergPartitionField));
		}
		spec->fields[spec->nfields++] = field;
	} while (accept(&lex, ','));

	skip_space(&lex);
	if (*lex.p != '\0')
		partition_by_error(&lex, psprintf("Unexpected \"%s\".", lex.p));

	pfree(ids);
	return spec;
}

char *
pg_iceberg_partition_spec_json(const IcebergPartitionSpec *spec)
{
	StringInfoData buf;
	int			i;

	initStringInfo(&buf);
	appendStringInfoString(&buf, "{\"spec-id\":0,\"fields\":[");
	for (i = 0; spec != NULL && i < spec->nfields; i++)
	{
		const IcebergPartitionField *field = &spec->fields[i];

		if (i > 0)
			appendStringInfoChar(&buf, ',');
		appendStringInfoString(&buf, "{\"name\":");
		escape_json(&buf, field->name);
		appendStringInfo(&buf, ",\"transform\":\"%s", transform_names[field->transform]);
		if (field->transform == ICEBERG_BUCKET || field->transform == ICEBERG_TRUNCATE)
			appendStringInfo(&buf, "[%d]", field->param);
		appendStringInfo(&buf, "\",\"source-id\":%d,\"field-id\":%d}",
						 field->source_id, field->field_id);
	}
	appendStringInfoString(&buf, "]}");
	return buf.data;
}

/* ------------------------------------------------------------------------
 * Values
 * ------------------------------------------------------------------------
 */

static void partition_value_error(const char *what) pg_attribute_noreturn();

static void
partition_value_error(const char *what)
{
	ereport(ERROR,
			(errcode(ERRCODE_DATA_EXCEPTION),
			 errmsg("cannot partition by %s", what),
			 errdetail("An Iceberg partition has no value for it.")));
}

static void truncate_out_of_range(int64 value, int64 width, const char *type) pg_attribute_noreturn();

static void
truncate_out_of_range(int64 value, int64 width, const char *type)
{
	ereport(ERROR,
			(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
			 errmsg("cannot partition " INT64_FORMAT " by truncate[" INT64_FORMAT "]",
					value, width),
			 errdetail("Truncated, it would be less than the least Iceberg %s.", type)));
}

static int64
floor_div(int64 a, int64 b)
{
	int64		q = a / b;

	if ((a % b != 0) && ((a < 0) != (b < 0)))
		q--;
	return q;
}

/* Days and microseconds from 1970-01-01, which is what Iceberg counts in. */
static int64
epoch_days(Oid typid, Datum value)
{
	if (typid == DATEOID)
	{
		DateADT		date = DatumGetDateADT(value);

		if (DATE_NOT_FINITE(date))
			partition_value_error("an infinite date");
		return (int64) date + EPOCH_DELTA_DAYS;
	}
	else
	{
		Timestamp	ts = DatumGetTimestamp(value);

		if (TIMESTAMP_NOT_FINITE(ts))
			partition_value_error("an infinite timestamp");
		return floor_div(ts, USECS_PER_DAY) + EPOCH_DELTA_DAYS;
	}
}

static int64
epoch_micros(Datum value)
{
	Timestamp	ts = DatumGetTimestamp(value);

	if (TIMESTAMP_NOT_FINITE(ts))
		partition_value_error("an infinite timestamp");
	return ts + EPOCH_DELTA_USECS;
}

/* A day from 1970 as Iceberg's "YYYY-MM-DD", for the years ISO writes in four digits. */
static void
append_date(StringInfo buf, int64 days)
{
	int			year;
	int			month;
	int			day;

	j2date((int) (days + UNIX_EPOCH_JDATE), &year, &month, &day);
	if (year < 1 || year > 9999)
		partition_value_error("a date outside the years 1 to 9999");
	appendStringInfo(buf, "%04d-%02d-%02d", year, month, day);
}

static void
append_quoted_date(StringInfo buf, int64 days)
{
	appendStringInfoChar(buf, '"');
	append_date(buf, days);
	appendStringInfoChar(buf, '"');
}

/* Microseconds into a day as "HH:MM:SS", and the fraction when there is one. */
static void
append_time(StringInfo buf, int64 micros)
{
	int64		seconds = micros / USECS_PER_SEC;

	appendStringInfo(buf, "%02d:%02d:%02d", (int) (seconds / 3600),
					 (int) (seconds / 60 % 60), (int) (seconds % 60));
	if (micros % USECS_PER_SEC != 0)
		appendStringInfo(buf, ".%06d", (int) (micros % USECS_PER_SEC));
}

static void
append_hex(StringInfo buf, const uint8 *bytes, int len)
{
	static const char digits[] = "0123456789ABCDEF";
	int			i;

	/* Upper case: Iceberg reads its hex back with a decoder that takes no other. */
	for (i = 0; i < len; i++)
	{
		appendStringInfoChar(buf, digits[bytes[i] >> 4]);
		appendStringInfoChar(buf, digits[bytes[i] & 0xf]);
	}
}

#ifdef HAVE_INT128
static int128
unscaled_of(const DlDecimal128 *d)
{
	return (int128) (((uint128) (uint64) d->high << 64) | d->low);
}

/* An unscaled integer at `scale` as the decimal Iceberg writes: "14.20". */
static void
append_decimal(StringInfo buf, int128 unscaled, int scale)
{
	char		digits[48];
	int			n = 0;
	uint128		magnitude = unscaled < 0 ? (uint128) -unscaled : (uint128) unscaled;
	int			i;

	do
	{
		digits[n++] = (char) ('0' + (int) (magnitude % 10));
		magnitude /= 10;
	} while (magnitude != 0 || n <= scale);

	appendStringInfoChar(buf, '"');
	if (unscaled < 0)
		appendStringInfoChar(buf, '-');
	for (i = n - 1; i >= 0; i--)
	{
		appendStringInfoChar(buf, digits[i]);
		if (i == scale && scale > 0)
			appendStringInfoChar(buf, '.');
	}
	appendStringInfoChar(buf, '"');
}
#endif

/* Murmur3, x86, 32-bit, seed 0: the hash Iceberg's bucket transform is defined by. */
static uint32
murmur3_32(const uint8 *data, size_t len)
{
	const uint32 c1 = 0xcc9e2d51;
	const uint32 c2 = 0x1b873593;
	uint32		h = 0;
	uint32		k;
	size_t		i;

	for (i = 0; i + 4 <= len; i += 4)
	{
		k = (uint32) data[i] | ((uint32) data[i + 1] << 8) |
			((uint32) data[i + 2] << 16) | ((uint32) data[i + 3] << 24);
		k *= c1;
		k = (k << 15) | (k >> 17);
		k *= c2;
		h ^= k;
		h = (h << 13) | (h >> 19);
		h = h * 5 + 0xe6546b64;
	}

	k = 0;
	switch (len & 3)
	{
		case 3:
			k ^= (uint32) data[i + 2] << 16;
			/* FALLTHROUGH */
		case 2:
			k ^= (uint32) data[i + 1] << 8;
			/* FALLTHROUGH */
		case 1:
			k ^= (uint32) data[i];
			k *= c1;
			k = (k << 15) | (k >> 17);
			k *= c2;
			h ^= k;
	}

	h ^= (uint32) len;
	h ^= h >> 16;
	h *= 0x85ebca6b;
	h ^= h >> 13;
	h *= 0xc2b2ae35;
	h ^= h >> 16;
	return h;
}

/* A number is hashed as the eight little-endian bytes of a 64-bit integer. */
static uint32
hash_long(int64 value)
{
	uint8		bytes[8];
	uint64		u = (uint64) value;
	int			i;

	for (i = 0; i < 8; i++)
		bytes[i] = (uint8) (u >> (8 * i));
	return murmur3_32(bytes, 8);
}

/* The bucket of a value, as Iceberg's spec defines one for its type. */
static int
bucket_of(Oid typid, int32 typmod, Datum value, int buckets)
{
	uint32		hash;

	switch (typid)
	{
		case INT2OID:
			hash = hash_long(DatumGetInt16(value));
			break;
		case INT4OID:
			hash = hash_long(DatumGetInt32(value));
			break;
		case INT8OID:
			hash = hash_long(DatumGetInt64(value));
			break;
		case DATEOID:
			hash = hash_long(epoch_days(typid, value));
			break;
		case TIMEOID:
			hash = hash_long(DatumGetTimeADT(value));
			break;
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
			hash = hash_long(epoch_micros(value));
			break;
		case UUIDOID:
			hash = murmur3_32(DatumGetUUIDP(value)->data, UUID_LEN);
			break;
		case NUMERICOID:
#ifdef HAVE_INT128
			{
				/*
				 * The unscaled integer's two's complement, big-endian, in as
				 * few bytes as hold it: Java's BigInteger.toByteArray().
				 */
				DlDecimal128 d;
				int128		unscaled;
				uint8		bytes[16];
				int			start = 0;
				int			i;

				dl_decimal_from_numeric(value, typmod, &d);
				unscaled = unscaled_of(&d);
				for (i = 0; i < 16; i++)
					bytes[i] = (uint8) ((uint128) unscaled >> (8 * (15 - i)));
				while (start < 15 &&
					   ((bytes[start] == 0x00 && (bytes[start + 1] & 0x80) == 0) ||
						(bytes[start] == 0xff && (bytes[start + 1] & 0x80) != 0)))
					start++;
				hash = murmur3_32(bytes + start, 16 - start);
				break;
			}
#else
			partition_value_error("a numeric on a platform without 128-bit integers");
#endif
		default:
			{
				/* text, varchar and bytea: the bytes, which for text are UTF-8. */
				struct varlena *v = (struct varlena *) DatumGetPointer(value);

				hash = murmur3_32((const uint8 *) VARDATA_ANY(v), VARSIZE_ANY_EXHDR(v));
				break;
			}
	}
	return (int) ((hash & (uint32) INT_MAX) % (uint32) buckets);
}

/*
 * v - (((v % w) + w) % w), step by step in the arithmetic of Java's int or
 * long -- a smallint column is an Iceberg int.  The width is one the spec
 * accepted (truncate_width_wraps()), so the remainder does not wrap; the
 * subtraction would for a value within the width of the type's least, whose
 * truncation the type cannot hold, and such a value is refused rather than
 * put in a partition Java's Iceberg and other engines would disagree about.
 */
static int64
truncate_integer(int64 value, int64 width, bool narrow)
{
	if (narrow)
	{
		int32		v = (int32) value;
		int32		w = (int32) width;
		int32		mod = (int32) ((uint32) (v % w) + (uint32) w) % w;

		if ((int64) v - mod < PG_INT32_MIN)
			truncate_out_of_range(value, width, "int");
		return (int32) ((uint32) v - (uint32) mod);
	}
	else
	{
		int64		mod = (int64) ((uint64) (value % width) + (uint64) width) % width;

		if (value < PG_INT64_MIN + mod)
			truncate_out_of_range(value, width, "long");
		return (int64) ((uint64) value - (uint64) mod);
	}
}

/* Appends one value through one transform, as its single-value JSON. */
static void
append_transformed(StringInfo buf, IcebergTransform transform, int param,
				   Oid typid, int32 typmod, Datum value)
{
	switch (transform)
	{
		case ICEBERG_YEAR:
		case ICEBERG_MONTH:
			{
				int			year;
				int			month;
				int			day;

				j2date((int) (epoch_days(typid, value) + UNIX_EPOCH_JDATE),
					   &year, &month, &day);
				appendStringInfo(buf, "%d", transform == ICEBERG_YEAR
								 ? year - 1970
								 : (year - 1970) * 12 + month - 1);
				return;
			}
		case ICEBERG_DAY:
			append_quoted_date(buf, epoch_days(typid, value));
			return;
		case ICEBERG_HOUR:
			appendStringInfo(buf, INT64_FORMAT,
							 floor_div(epoch_micros(value), USECS_PER_HOUR));
			return;
		case ICEBERG_BUCKET:
			appendStringInfo(buf, "%d", bucket_of(typid, typmod, value, param));
			return;
		case ICEBERG_TRUNCATE:
			switch (typid)
			{
				case INT2OID:
					appendStringInfo(buf, INT64_FORMAT,
									 truncate_integer(DatumGetInt16(value), param, true));
					return;
				case INT4OID:
					appendStringInfo(buf, INT64_FORMAT,
									 truncate_integer(DatumGetInt32(value), param, true));
					return;
				case INT8OID:
					appendStringInfo(buf, INT64_FORMAT,
									 truncate_integer(DatumGetInt64(value), param, false));
					return;
				case NUMERICOID:
#ifdef HAVE_INT128
					{
						DlDecimal128 d;
						int128		unscaled;
						int128		truncated;
						uint128		magnitude;
						int			digits = 0;
						int			precision;
						int			scale;

						dl_decimal_from_numeric(value, typmod, &d);
						(void) dl_decimal_typmod(typmod, &precision, &scale);
						unscaled = unscaled_of(&d);
						truncated = unscaled - (((unscaled % param) + param) % param);
						magnitude = truncated < 0 ? -(uint128) truncated : (uint128) truncated;
						do
						{
							digits++;
							magnitude /= 10;
						} while (magnitude != 0);
						if (digits > precision)
							ereport(ERROR,
									(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
									 errmsg("iceberg: truncated decimal partition value overflows numeric(%d,%d)",
											precision, scale)));
						append_decimal(buf, truncated, scale);
						return;
					}
#else
					partition_value_error("a numeric on a platform without 128-bit integers");
#endif
				case BYTEAOID:
					{
						bytea	   *v = DatumGetByteaPP(value);
						int			len = Min(VARSIZE_ANY_EXHDR(v), param);

						appendStringInfoChar(buf, '"');
						append_hex(buf, (const uint8 *) VARDATA_ANY(v), len);
						appendStringInfoChar(buf, '"');
						return;
					}
				default:
					{
						/* A string keeps its first `param` characters, not bytes. */
						text	   *v = DatumGetTextPP(value);
						const char *s = VARDATA_ANY(v);
						int			len = VARSIZE_ANY_EXHDR(v);
						int			end = 0;
						int			chars;

						for (chars = 0; chars < param && end < len; chars++)
							end += pg_mblen(s + end);
						escape_json(buf, pnstrdup(s, Min(end, len)));
						return;
					}
			}
		case ICEBERG_IDENTITY:
			break;
	}

	switch (typid)
	{
		case BOOLOID:
			appendStringInfoString(buf, DatumGetBool(value) ? "true" : "false");
			return;
		case INT2OID:
			appendStringInfo(buf, "%d", (int) DatumGetInt16(value));
			return;
		case INT4OID:
			appendStringInfo(buf, "%d", DatumGetInt32(value));
			return;
		case INT8OID:
			appendStringInfo(buf, INT64_FORMAT, DatumGetInt64(value));
			return;
		case FLOAT4OID:
		case FLOAT8OID:
			{
				double		f = typid == FLOAT4OID ? DatumGetFloat4(value)
					: DatumGetFloat8(value);
				char		numbuf[DOUBLE_SHORTEST_DECIMAL_LEN];

				if (isnan(f) || isinf(f))
					partition_value_error(isnan(f) ? "NaN" : "an infinite number");

				/*
				 * Always use Ryu shortest-decimal formatting (never float4out/
				 * float8out, which depend on extra_float_digits), and include
				 * a fraction when there is none: Iceberg reads a float/double
				 * only from a JSON floating-point number and refuses 0 where
				 * it expects 0.0.
				 */
				if (typid == FLOAT4OID)
					float_to_shortest_decimal_buf(DatumGetFloat4(value), numbuf);
				else
					double_to_shortest_decimal_buf(DatumGetFloat8(value), numbuf);

				appendStringInfoString(buf, numbuf);
				if (strpbrk(numbuf, ".eE") == NULL)
					appendStringInfoString(buf, ".0");
				return;
			}
		case NUMERICOID:
#ifdef HAVE_INT128
			{
				DlDecimal128 d;
				int			precision;
				int			scale;

				dl_decimal_from_numeric(value, typmod, &d);
				(void) dl_decimal_typmod(typmod, &precision, &scale);
				append_decimal(buf, unscaled_of(&d), scale);
				return;
			}
#else
			partition_value_error("a numeric on a platform without 128-bit integers");
#endif
		case BYTEAOID:
			{
				bytea	   *v = DatumGetByteaPP(value);

				appendStringInfoChar(buf, '"');
				append_hex(buf, (const uint8 *) VARDATA_ANY(v), VARSIZE_ANY_EXHDR(v));
				appendStringInfoChar(buf, '"');
				return;
			}
		case UUIDOID:
			escape_json(buf, DatumGetCString(DirectFunctionCall1(uuid_out, value)));
			return;
		case DATEOID:
			append_quoted_date(buf, epoch_days(typid, value));
			return;
		case TIMEOID:
			{
				TimeADT		time = DatumGetTimeADT(value);

				pg_iceberg_check_time(time, NULL);
				appendStringInfoChar(buf, '"');
				append_time(buf, time);
				appendStringInfoChar(buf, '"');
				return;
			}
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
			{
				int64		micros = epoch_micros(value);
				int64		days = floor_div(micros, USECS_PER_DAY);

				appendStringInfoChar(buf, '"');
				append_date(buf, days);
				appendStringInfoChar(buf, 'T');
				append_time(buf, micros - days * USECS_PER_DAY);
				if (typid == TIMESTAMPTZOID)
					appendStringInfoString(buf, "+00:00");
				appendStringInfoChar(buf, '"');
				return;
			}
		default:
			escape_json(buf, text_to_cstring(DatumGetTextPP(value)));
			return;
	}
}

/*
 * A partition value as a directory name: the value as JSON shows it, without
 * the quotes, escaped to what any store takes, and cut short when long.  The
 * directory is for whoever looks at the files; the partition is what the
 * commit reports, so two values that share a cut-short name do no harm.
 */
static void
append_path_value(StringInfo path, const char *json)
{
	static const char digits[] = "0123456789ABCDEF";
	size_t		len = strlen(json);
	size_t		start = 0;
	size_t		written = 0;
	size_t		i;

	if (len >= 2 && json[0] == '"' && json[len - 1] == '"')
	{
		start = 1;
		len--;
	}
	for (i = start; i < len; i++)
	{
		unsigned char c = (unsigned char) json[i];
		bool		safe = (isalnum(c) || c == '-' || c == '_' || c == '.');
		size_t		step = safe ? 1 : 3;

		if (written + step > PARTITION_PATH_PART_MAX)
			break;
		if (safe)
			appendStringInfoChar(path, (char) c);
		else
		{
			appendStringInfoChar(path, '%');
			appendStringInfoChar(path, digits[c >> 4]);
			appendStringInfoChar(path, digits[c & 0xf]);
		}
		written += step;
	}
}

void
pg_iceberg_partition_of(const IcebergPartitionSpec *spec, TupleDesc tupdesc,
						const Datum *values, const bool *nulls, StringInfo json,
						StringInfo path)
{
	StringInfoData value;
	int			i;

	initStringInfo(&value);
	appendStringInfoChar(json, '{');
	for (i = 0; i < spec->nfields; i++)
	{
		const IcebergPartitionField *field = &spec->fields[i];
		Form_pg_attribute attr = TupleDescAttr(tupdesc, field->attno);

		resetStringInfo(&value);
		if (nulls[field->attno])
			appendStringInfoString(&value, "null");
		else
			append_transformed(&value, field->transform, field->param,
							   attr->atttypid, attr->atttypmod,
							   values[field->attno]);

		if (i > 0)
		{
			appendStringInfoChar(json, ',');
			appendStringInfoChar(path, '/');
		}
		escape_json(json, field->name);
		appendStringInfoChar(json, ':');
		appendStringInfoString(json, value.data);

		append_path_value(path, field->name);
		appendStringInfoChar(path, '=');
		append_path_value(path, value.data);
	}
	appendStringInfoChar(json, '}');
	pfree(value.data);
}

char *
pg_iceberg_transform_json(const char *transform, Oid typid, int32 typmod,
						  Datum value)
{
	StringInfoData buf;
	IcebergTransform which = ICEBERG_IDENTITY;
	int			param = 0;
	int			i;

	for (i = ICEBERG_IDENTITY; i <= ICEBERG_TRUNCATE; i++)
	{
		size_t		len = strlen(transform_names[i]);

		if (strncmp(transform, transform_names[i], len) == 0 &&
			(transform[len] == '\0' || transform[len] == '['))
		{
			which = (IcebergTransform) i;
			if (transform[len] == '[')
				param = atoi(transform + len + 1);
			break;
		}
	}
	if (i > ICEBERG_TRUNCATE ||
		((which == ICEBERG_BUCKET || which == ICEBERG_TRUNCATE) != (param > 0)))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("\"%s\" is not a transform", transform)));
	if (!transform_takes(which, typid))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("%s cannot partition by type %s", transform,
						format_type_be(typid))));
	if (truncate_width_wraps(which, param, typid))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("%s cannot partition by type %s", transform,
						format_type_be(typid)),
				 errdetail("A truncate of an integer column takes a width of at most %d.",
						   TRUNCATE_INT_MAX_WIDTH)));

	initStringInfo(&buf);
	append_transformed(&buf, which, param, typid, typmod, value);
	return buf.data;
}
