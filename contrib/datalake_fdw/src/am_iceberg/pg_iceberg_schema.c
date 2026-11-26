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
 * pg_iceberg_schema.c
 *	  A lake table's Iceberg schema, from its columns.
 *
 * The types are the ones the Parquet writer writes them as
 * (format/arrow_support.cpp), named the way the Iceberg spec names them.  The
 * two lists have to agree: another engine reads the file by the schema, and
 * this one reads it by what the file says.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/am_iceberg/pg_iceberg_schema.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "catalog/pg_type.h"
#include "lib/stringinfo.h"
#include "utils/builtins.h"
#include "utils/json.h"
#include "utils/lsyscache.h"

#include "am_iceberg/pg_iceberg_schema.h"
#include "format/decimal.h"

int32 *
pg_iceberg_field_ids(TupleDesc tupdesc)
{
	int32	   *ids = palloc0(Max(tupdesc->natts, 1) * sizeof(int32));
	int32		next = 1;
	int			i;

	for (i = 0; i < tupdesc->natts; i++)
	{
		if (!TupleDescAttr(tupdesc, i)->attisdropped)
			ids[i] = next++;
	}
	return ids;
}

/* The Iceberg primitive type a column is written as. */
static const char *
iceberg_type_name(Oid typid, int32 typmod)
{
	switch (typid)
	{
		case NUMERICOID:
			{
				int			precision;
				int			scale;

				if (!dl_decimal_typmod(typmod, &precision, &scale))
					return NULL;
				return psprintf("decimal(%d,%d)", precision, scale);
			}
		case BOOLOID:
			return "boolean";
		case INT2OID:
		case INT4OID:
			return "int";
		case INT8OID:
			return "long";
		case FLOAT4OID:
			return "float";
		case FLOAT8OID:
			return "double";
		case TEXTOID:
		case VARCHAROID:
			return "string";
		case BYTEAOID:
			return "binary";
		case DATEOID:
			return "date";
		case TIMEOID:
			return "time";
		case TIMESTAMPOID:
			return "timestamp";
		case TIMESTAMPTZOID:
			return "timestamptz";
		case UUIDOID:
			return "uuid";
		default:
			return NULL;
	}
}

char *
pg_iceberg_schema_json(TupleDesc tupdesc)
{
	StringInfoData buf;
	int32	   *ids = pg_iceberg_field_ids(tupdesc);
	bool		first = true;
	int			i;

	initStringInfo(&buf);
	appendStringInfoString(&buf, "{\"type\":\"struct\",\"schema-id\":0,\"fields\":[");
	for (i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(tupdesc, i);
		const char *type;

		if (attr->attisdropped)
			continue;

		type = iceberg_type_name(attr->atttypid, attr->atttypmod);
		if (type == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("iceberg: column \"%s\" has type %s, which has no Iceberg type yet",
							NameStr(attr->attname),
							format_type_with_typemod(attr->atttypid,
													 attr->atttypmod))));

		if (!first)
			appendStringInfoChar(&buf, ',');
		first = false;
		appendStringInfo(&buf, "{\"id\":%d,\"name\":", ids[i]);
		escape_json(&buf, NameStr(attr->attname));
		appendStringInfo(&buf, ",\"required\":%s,\"type\":\"%s\"}",
						 attr->attnotnull ? "true" : "false", type);
	}
	appendStringInfoString(&buf, "]}");
	pfree(ids);
	return buf.data;
}

void
pg_iceberg_check_time(TimeADT time, const char *relname)
{
	if (time < USECS_PER_DAY)
		return;
	if (relname == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
				 errmsg("iceberg: time 24:00:00 cannot be written to a lake table"),
				 errdetail("An Iceberg time ends before 24:00:00.")));
	ereport(ERROR,
			(errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
			 errmsg("iceberg: a data file of table \"%s\" holds the time 24:00:00",
					relname),
			 errdetail("An Iceberg time ends before 24:00:00.")));
}
