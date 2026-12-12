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
 * pg_iceberg_schema.h
 *	  A lake table's Iceberg schema, from its columns.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/am_iceberg/pg_iceberg_schema.h
 *
 *-------------------------------------------------------------------------
 */

#ifndef PG_ICEBERG_SCHEMA_H
#define PG_ICEBERG_SCHEMA_H

#include "access/tupdesc.h"
#include "utils/date.h"

/*
 * The Iceberg field id of each attribute of `tupdesc`, indexed by attribute
 * number less one: the live columns are numbered 1..n in order, and a dropped
 * column gets 0.  This is what a new table's ids are; a table whose columns
 * have changed since would need its ids kept, which is not done yet -- ALTER
 * TABLE is refused for lake tables.
 */
extern int32 *pg_iceberg_field_ids(TupleDesc tupdesc);

/*
 * The schema as the Iceberg JSON a CreateTable carries:
 * {"type":"struct","schema-id":0,"fields":[{"id":1,"name":...,"required":...,
 * "type":...}, ...]}.  Every column's type has to be one a lake table
 * accepts, which CREATE TABLE has already checked.
 */
extern char *pg_iceberg_schema_json(TupleDesc tupdesc);

/*
 * Raises an error for a time an Iceberg time cannot hold.  An Iceberg time is
 * a time of day in microseconds, and the day ends a microsecond before
 * 24:00:00, which PostgreSQL also admits.  `relname` is the table a data file
 * holding the time was read from, or NULL for a time being written.
 */
extern void pg_iceberg_check_time(TimeADT time, const char *relname);

#endif							/* PG_ICEBERG_SCHEMA_H */
