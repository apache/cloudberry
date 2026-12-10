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
 * pg_iceberg_modify.h
 *	  The modify routines the table access method hands a lake table's
 *	  changed rows to.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/am_iceberg/pg_iceberg_modify.h
 *
 *-------------------------------------------------------------------------
 */

#ifndef PG_ICEBERG_MODIFY_H
#define PG_ICEBERG_MODIFY_H

#include "executor/tuptable.h"
#include "nodes/nodes.h"
#include "utils/relcache.h"

#include "am_iceberg/pg_iceberg_options.h"
#include "common/file_system_wrapper.h"

/* Installs the executor hooks and transaction callbacks.  From _PG_init. */
extern void pg_iceberg_modify_init(void);

/*
 * dml_init: on the coordinator, which initializes the whole plan before
 * dispatching it, a write that could not be committed is refused here,
 * before any segment writes a file.
 */
extern void pg_iceberg_begin_modify(Relation rel, CmdType operation);

/* tuple_insert: the row goes to the table's data writer. */
extern void pg_iceberg_exec_insert(Relation rel, TupleTableSlot *slot);

/*
 * The table's volume, mounted with the table owner's credentials.  A lake
 * table's files are reached as its owner: whoever may read or write the table
 * may do so without being given the volume, and the volume's keys are never
 * anyone else's.  *base is the volume's base path without a trailing slash;
 * every path in the mount is relative to it.
 */
extern DatalakeFileSystem pg_iceberg_open_volume(const IcebergTableInfo *info,
												 Oid owner, char **base);

/* Format a random RFC 4122 v4 UUID into out (at least 37 bytes). */
extern void pg_iceberg_new_uuid(char *out);

#endif							/* PG_ICEBERG_MODIFY_H */
