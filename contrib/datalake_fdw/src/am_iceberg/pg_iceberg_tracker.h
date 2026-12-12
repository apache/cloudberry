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
 * pg_iceberg_tracker.h
 *	  What a transaction has written to each lake table, committed as one
 *	  snapshot when the transaction commits.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/am_iceberg/pg_iceberg_tracker.h
 *
 *-------------------------------------------------------------------------
 */

#ifndef PG_ICEBERG_TRACKER_H
#define PG_ICEBERG_TRACKER_H

#include "meta/iceberg_meta_engine.h"

/* Installs the transaction callbacks.  From pg_iceberg_modify_init(). */
extern void pg_iceberg_tracker_init(void);

/*
 * The files a statement wrote to `relid`, on the coordinator, once the
 * statement is done.  They are the transaction's until it commits, and go
 * when it or the savepoint around the statement rolls back.
 */
extern void pg_iceberg_tracker_add(Oid relid, const MetaDataFile *files, int nfiles);

/*
 * The version of `relid` a statement reads, on the coordinator: the table's
 * current one with what this transaction has written to it so far.
 *
 * A statement that changes the table's rows (`changing`) locks the current
 * version first, until the transaction ends, so that no other writer commits
 * in between what it reads and what it commits; and the first such statement
 * notes the snapshot it read, which the commit is checked against.
 */
extern char *pg_iceberg_tracker_version(Oid relid, bool changing);

/*
 * Paths of files written or staged for `relid` in this transaction (String
 * nodes copied into the caller's context), so a DROP TABLE with purge_on_drop
 * in the same transaction can remove them at commit.
 */
extern List *pg_iceberg_tracker_collect_paths(Oid relid);

#endif							/* PG_ICEBERG_TRACKER_H */
