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
 * pg_iceberg_tracker.c
 *	  What a transaction has written to each lake table, committed as one
 *	  snapshot when the transaction commits.
 *
 * Each statement's files are added to its table's list when the statement is
 * done, and nothing is committed until the transaction is: at PRE_COMMIT the
 * coordinator locks the table's current version, has the agent stage every
 * file the transaction wrote on it as one snapshot, and moves the table's
 * pointer to what was staged.  A transaction is one snapshot, however many
 * statements wrote it.
 *
 * Until then the transaction reads its own writes from a version staged the
 * same way and kept to itself: when a statement reads a table the transaction
 * has written, the files written so far are staged on the current version,
 * and the statement reads that.  It is staged again only when something
 * changed -- a file added, a savepoint rolled back, another transaction
 * committed -- and the commit reuses it when nothing did.  The versions staged
 * and not committed are left behind, unreferenced, like the files of a
 * transaction that rolls back.
 *
 * A savepoint rolled back takes the files its statements added with it.
 * PREPARE TRANSACTION is refused: what a prepared transaction wrote would
 * have to be committed by whoever commits it, which may be another session.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/am_iceberg/pg_iceberg_tracker.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/table.h"
#include "access/xact.h"
#include "nodes/value.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/uuid.h"

#include "am_iceberg/pg_iceberg_modify.h"
#include "am_iceberg/pg_iceberg_options.h"
#include "am_iceberg/pg_iceberg_tracker.h"
#include "meta/engine_builtin/builtin_catalog.h"
#include "meta/iceberg_meta_engine.h"

/* A file the transaction wrote, and the transaction level of the statement that did. */
typedef struct TrackedFile
{
	MetaDataFile file;
	int			level;
} TrackedFile;

/* One table the transaction has written. */
typedef struct TrackedTable
{
	Oid			relid;
	List	   *files;			/* TrackedFile, in the order written */

	/* The version last staged for reading, which the commit may reuse. */
	char	   *staged;			/* NULL when there is none */
	char	   *staged_base;	/* the version it was staged on */
	int			staged_nfiles;	/* how many of `files` it holds */
	List	   *staged_history; /* char *: every staged metadata file in this tx */
} TrackedTable;

static MemoryContext tracker_context = NULL;
static List *tracked = NIL;

static TrackedTable *
tracked_table(Oid relid, bool create)
{
	TrackedTable *table;
	MemoryContext oldcontext;
	ListCell   *lc;

	foreach(lc, tracked)
	{
		table = (TrackedTable *) lfirst(lc);
		if (table->relid == relid)
			return table;
	}
	if (!create)
		return NULL;

	if (tracker_context == NULL)
		tracker_context = AllocSetContextCreate(TopTransactionContext,
												"iceberg transaction writes",
												ALLOCSET_DEFAULT_SIZES);
	oldcontext = MemoryContextSwitchTo(tracker_context);
	table = palloc0(sizeof(TrackedTable));
	table->relid = relid;
	tracked = lappend(tracked, table);
	MemoryContextSwitchTo(oldcontext);
	return table;
}

static void
forget_staged(TrackedTable *table)
{
	table->staged = NULL;
	table->staged_base = NULL;
	table->staged_nfiles = 0;
}

void
pg_iceberg_tracker_add(Oid relid, const MetaDataFile *files, int nfiles)
{
	TrackedTable *table = tracked_table(relid, true);
	MemoryContext oldcontext = MemoryContextSwitchTo(tracker_context);
	int			level = GetCurrentTransactionNestLevel();
	int			i;

	for (i = 0; i < nfiles; i++)
	{
		TrackedFile *tracked_file = palloc(sizeof(TrackedFile));

		tracked_file->file.path = pstrdup(files[i].path);
		tracked_file->file.file_size = files[i].file_size;
		tracked_file->file.record_count = files[i].record_count;
		tracked_file->level = level;
		table->files = lappend(table->files, tracked_file);
	}
	MemoryContextSwitchTo(oldcontext);
}

/*
 * Every file the transaction wrote to the table, staged on `head` as one
 * snapshot; the new version's location, which nothing points at yet.
 */
static char *
stage_on(TrackedTable *table, const BuiltinHead *head)
{
	const IcebergMetaEngine *engine = get_meta_engine();
	Relation	rel = table_open(table->relid, NoLock);
	IcebergTableInfo *info = pg_iceberg_get_table_info_rel(rel);
	MetaDataFile *files;
	MetaCtx		ctx;
	MetaStageResult staged;
	MetaAppendRequest request;
	char		operation_id[UUID_LEN * 2 + 5];
	ListCell   *lc;
	int			n = 0;
	DlErrCode	rc;

	files = palloc(Max(list_length(table->files), 1) * sizeof(MetaDataFile));
	foreach(lc, table->files)
	{
		TrackedFile *tracked_file = (TrackedFile *) lfirst(lc);

		files[n++] = tracked_file->file;
	}

	pg_iceberg_new_uuid(operation_id);
	builtin_catalog_version_ctx(info, rel->rd_rel->relowner,
								head->metadata_location, &ctx);
	request.expected_table_uuid = head->table_uuid;
	request.operation_id = operation_id;
	request.files = files;
	request.nfiles = n;
	rc = meta_engine_append(engine, &ctx, &request, &staged);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "append");

	pfree(files);
	table_close(rel, NoLock);
	return staged.staging_id;
}

/*
 * The version staged for the transaction's reads, staged again unless it
 * holds every file written so far on `head`.
 */
static const char *
staged_on(TrackedTable *table, const BuiltinHead *head)
{
	char	   *staged;

	if (table->staged != NULL &&
		table->staged_nfiles == list_length(table->files) &&
		strcmp(table->staged_base, head->metadata_location) == 0)
		return table->staged;

	staged = stage_on(table, head);
	table->staged = MemoryContextStrdup(tracker_context, staged);
	table->staged_base = MemoryContextStrdup(tracker_context, head->metadata_location);
	table->staged_nfiles = list_length(table->files);
	{
		MemoryContext oldcontext = MemoryContextSwitchTo(tracker_context);

		table->staged_history = lappend(table->staged_history, table->staged);
		MemoryContextSwitchTo(oldcontext);
	}
	return table->staged;
}

char *
pg_iceberg_tracker_version(Oid relid)
{
	TrackedTable *table = tracked_table(relid, false);
	BuiltinHead head;

	if (!builtin_catalog_head_mvcc(relid, &head))
	{
		/*
		 * Under REPEATABLE READ, a table created concurrently after our
		 * snapshot began has no visible HEAD row; return NULL (empty scan)
		 * if it exists in the catalog snapshot, matching heap semantics.
		 */
		if (builtin_catalog_head(relid, &head))
			return NULL;
		elog(ERROR, "iceberg table \"%s\" has no current version",
			 get_rel_name(relid));
	}

	if (table == NULL || table->files == NIL)
		return head.metadata_location;
	return pstrdup(staged_on(table, &head));
}

List *
pg_iceberg_tracker_collect_paths(Oid relid)
{
	TrackedTable *table = tracked_table(relid, false);
	List	   *paths = NIL;
	ListCell   *lc;

	if (table == NULL)
		return NIL;
	foreach(lc, table->files)
	{
		TrackedFile *tf = (TrackedFile *) lfirst(lc);

		paths = lappend(paths, makeString(pstrdup(tf->file.path)));
	}
	foreach(lc, table->staged_history)
		paths = lappend(paths, makeString(pstrdup((const char *) lfirst(lc))));
	return paths;
}

/*
 * Commit what the transaction wrote: each table's files, as one snapshot on
 * its current version, which the table's pointer is moved to.
 */
static void
commit_tracked(void)
{
	ListCell   *lc;

	foreach(lc, tracked)
	{
		TrackedTable *table = (TrackedTable *) lfirst(lc);
		BuiltinHead head;

		if (table->files == NIL)
			continue;

		/* Dropped by the transaction: its files go with it. */
		if (!builtin_catalog_head(table->relid, &head))
			continue;

		builtin_catalog_lock_head(table->relid, &head);
		builtin_catalog_swap(table->relid, head.metadata_location,
							 staged_on(table, &head));
	}
}

static void
forget_tracked(void)
{
	tracked = NIL;
	tracker_context = NULL;		/* under TopTransactionContext, gone with it */
}

static void
tracker_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_PRE_COMMIT:
			commit_tracked();
			break;
		case XACT_EVENT_PRE_PREPARE:
			{
				ListCell   *lc;

				foreach(lc, tracked)
				{
					if (((TrackedTable *) lfirst(lc))->files != NIL)
						ereport(ERROR,
								(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
								 errmsg("iceberg: PREPARE TRANSACTION of a transaction that wrote a lake table is not supported")));
				}
			}
			break;
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_PARALLEL_COMMIT:
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PARALLEL_ABORT:
		case XACT_EVENT_PREPARE:
			forget_tracked();
			break;
		default:
			break;
	}
}

/*
 * A savepoint rolled back takes what its statements wrote; one
 * released hands it to the level around it.
 */
static void
tracker_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
						 SubTransactionId parentSubid, void *arg)
{
	int			level = GetCurrentTransactionNestLevel();
	ListCell   *lc;

	if (event != SUBXACT_EVENT_ABORT_SUB && event != SUBXACT_EVENT_COMMIT_SUB)
		return;

	foreach(lc, tracked)
	{
		TrackedTable *table = (TrackedTable *) lfirst(lc);
		ListCell   *flc;

		foreach(flc, table->files)
		{
			TrackedFile *tracked_file = (TrackedFile *) lfirst(flc);

			if (tracked_file->level < level)
				continue;
			if (event == SUBXACT_EVENT_COMMIT_SUB)
				tracked_file->level = level - 1;
			else
			{
				table->files = foreach_delete_current(table->files, flc);
				forget_staged(table);
			}
		}
	}
}

void
pg_iceberg_tracker_init(void)
{
	RegisterXactCallback(tracker_xact_callback, NULL);
	RegisterSubXactCallback(tracker_subxact_callback, NULL);
}
