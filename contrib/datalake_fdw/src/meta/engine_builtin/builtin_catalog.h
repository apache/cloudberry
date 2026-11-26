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
 * builtin_catalog.h
 *	  The Builtin catalog: each table's current version, kept on the
 *	  coordinator.
 *
 * A catalog server of type "builtin" names no catalog service.  The pointer
 * to each of its tables' current metadata file -- the table's HEAD -- is a
 * row in an extension table on the coordinator, and everything else about the
 * table is in the files that pointer reaches.  Moving the pointer is an update
 * of that row, so it commits and rolls back with the transaction that made it,
 * and a transaction that moves several moves all of them or none.
 *
 * This is not a second metadata engine.  The engine is the one every lake
 * table goes through; what this layer adds is the part a catalog service would
 * otherwise do -- remembering which version is current -- and it hands the
 * engine that version by location, so the engine holds no state for these
 * tables at all.
 *
 * Two commit regimes follow, and a caller writing to a lake table has to know
 * which one it is in:
 *
 *	- Builtin: the new version becomes current exactly when the transaction
 *	  commits.  A conflicting writer is refused while its own transaction is
 *	  still open, by builtin_catalog_swap().
 *	- External catalogs: the catalog's commit is a remote call the
 *	  transaction cannot take back, so between that call and the local commit
 *	  there is a window in which the two can disagree.
 *
 * The rows exist on the coordinator only, and are read and written there only:
 * the segments never need a table's HEAD, which the coordinator puts in each
 * plan.
 *
 * Each row also names the database that created the table, and only that
 * database may use it.  CREATE DATABASE ... TEMPLATE copies the rows but not
 * the files they point at, so in a copy the table's HEAD is refused to every
 * reader and writer, and dropping the table there removes the row alone.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/meta/engine_builtin/builtin_catalog.h
 *
 *-------------------------------------------------------------------------
 */

#ifndef BUILTIN_CATALOG_H
#define BUILTIN_CATALOG_H

#include "am_iceberg/pg_iceberg_options.h"
#include "meta/iceberg_meta_engine.h"

/* A Builtin table's current version. */
typedef struct BuiltinHead
{
	char	   *table_uuid;
	char	   *metadata_location;
	Oid			database_oid;	/* the database that created the table */
} BuiltinHead;

/* Installs the transaction callbacks.  Called once, from _PG_init. */
extern void builtin_catalog_init(void);

/* Whether the table's catalog server is a Builtin one. */
extern bool builtin_catalog_serves(const IcebergTableInfo *info);

/*
 * Create the table's first version through the metadata engine, under the
 * table's own directory of the volume, and record it as the HEAD.  Coordinator
 * only.  partition_spec_json is NULL for an unpartitioned table.
 */
extern void builtin_catalog_create(Oid relid, const IcebergTableInfo *info,
								   const char *schema_json,
								   const char *partition_spec_json);

/*
 * Forget the table: remove its HEAD.  Writes the removed HEAD into *removed
 * (if non-NULL) and returns true, or returns false when the table had none --
 * it is not a Builtin table.  Safe to call for any relation, and on any node;
 * only the coordinator holds rows.
 */
extern bool builtin_catalog_forget(Oid relid, BuiltinHead *removed);

/*
 * Delete what the version reaches (plus any uncommitted extra_paths written
 * earlier in the same transaction) once the transaction has committed, if it
 * does.  Uses owner_userid's credentials for the volume, matching reads and
 * writes.  A purge cannot be undone, and a DROP that rolls back must leave the
 * table readable, so it waits for the commit; a failure then can only be
 * reported, as a WARNING.
 */
extern void builtin_catalog_purge_at_commit(const IcebergTableInfo *info,
											const BuiltinHead *head,
											Oid owner_userid,
											List *extra_paths);

/* The table's HEAD as of now (catalog snapshot), or false if not Builtin. */
extern bool builtin_catalog_head(Oid relid, BuiltinHead *out);

/*
 * The table's HEAD as seen by the active MVCC snapshot (for read paths so
 * REPEATABLE READ and multi-table statements see a consistent snapshot).
 */
extern bool builtin_catalog_head_mvcc(Oid relid, BuiltinHead *out);

/*
 * The table's HEAD, locked until the transaction ends: a writer that holds it
 * is waited for, and what it committed is what this returns.  A write that
 * starts from here and swaps to its own version cannot be refused, so
 * appends -- which do not depend on what they are appended to -- queue
 * behind each other instead of failing.
 *
 * With `as_of_snapshot`, the HEAD locked must also be the one the active
 * snapshot sees: a version committed after the snapshot was taken -- found
 * here, or committed by the writer this waited for -- is a serialization
 * failure instead.
 */
extern void builtin_catalog_lock_head(Oid relid, bool as_of_snapshot,
									  BuiltinHead *out);

/*
 * Make `next` the table's HEAD, provided `base` still is.  The row is locked
 * until the transaction ends, so a second writer waits for the first; when
 * the first commits, the second finds its base gone and is refused with a
 * serialization failure, and nothing it staged becomes current.
 */
extern void builtin_catalog_swap(Oid relid, const char *base, const char *next);

/* The table directory relative to the volume's base path: <schema>/<table>_<relid>. */
extern char *builtin_catalog_table_dir(Oid relid, const IcebergTableInfo *info);

/*
 * The context an engine call on one version of the table takes: the version
 * by location, the volume's settings and `userid`'s credentials for it.
 * Copied into the current memory context.
 */
extern void builtin_catalog_version_ctx(const IcebergTableInfo *info, Oid userid,
										const char *metadata_location,
										MetaCtx *ctx);

#endif							/* BUILTIN_CATALOG_H */
