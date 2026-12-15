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
 * pg_iceberg_partition.h
 *	  Iceberg's hidden partitioning of lake tables: the partition_by option,
 *	  the spec it makes, and the partition of each row written.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/am_iceberg/pg_iceberg_partition.h
 *
 *-------------------------------------------------------------------------
 */

#ifndef PG_ICEBERG_PARTITION_H
#define PG_ICEBERG_PARTITION_H

#include "access/tupdesc.h"
#include "lib/stringinfo.h"

typedef enum IcebergTransform
{
	ICEBERG_IDENTITY,
	ICEBERG_YEAR,
	ICEBERG_MONTH,
	ICEBERG_DAY,
	ICEBERG_HOUR,
	ICEBERG_BUCKET,
	ICEBERG_TRUNCATE
} IcebergTransform;

typedef struct IcebergPartitionField
{
	IcebergTransform transform;
	int			param;			/* bucket's N, truncate's W; 0 otherwise */
	int			attno;			/* the source column, 0-based */
	int32		source_id;		/* its Iceberg field id */
	int32		field_id;		/* the partition field's own id */
	char	   *name;			/* the partition field's name */
} IcebergPartitionField;

typedef struct IcebergPartitionSpec
{
	int			nfields;
	IcebergPartitionField *fields;
} IcebergPartitionSpec;

/*
 * The spec a table's partition_by option declares, against the table's
 * columns; NULL when the option is empty, which is an unpartitioned table.
 * Raises an error saying what is wrong with an option that cannot be one.
 */
extern IcebergPartitionSpec *pg_iceberg_partition_spec(const char *partition_by,
													   TupleDesc tupdesc);

/* The spec as Iceberg's JSON, which the engine creates the table with. */
extern char *pg_iceberg_partition_spec_json(const IcebergPartitionSpec *spec);

/*
 * The partition of a row, which `values` and `nulls` hold as the table's
 * descriptor lays it out, with every varlena detoasted.  `json` gets the
 * partition as the commit reports it -- an object from each field's name to
 * its value in Iceberg's single-value JSON -- and `path` the directory its
 * files go in, relative to the table's data directory.  Raises an error for a
 * value no partition can hold.
 */
extern void pg_iceberg_partition_of(const IcebergPartitionSpec *spec,
									TupleDesc tupdesc, const Datum *values,
									const bool *nulls, StringInfo json,
									StringInfo path);

/*
 * One value through one transform, as single-value JSON: what a partition
 * field holds for it.  For the tests; `transform` is as partition_by spells
 * it -- "identity", "day", "bucket[16]", ...
 */
extern char *pg_iceberg_transform_json(const char *transform, Oid typid,
									   int32 typmod, Datum value);

#endif							/* PG_ICEBERG_PARTITION_H */
