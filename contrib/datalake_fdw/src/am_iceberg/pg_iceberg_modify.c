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
 * pg_iceberg_modify.c
 *	  INSERT, UPDATE and DELETE of lake tables: the modify routines the table
 *	  access method hands each row to, on the segments, and the collection of
 *	  the files they wrote, on the coordinator.
 *
 * The access method's dml_init, tuple_insert, tuple_update and tuple_delete
 * come here (pg_iceberg_begin_modify(), pg_iceberg_exec_insert(), ...).  For
 * each table a statement writes, a segment keeps an IcebergModifyDesc: where
 * the table's files go, and the two writers it hands rows to -- the data
 * writer (pg_iceberg_data_writer.c), for the rows an INSERT or UPDATE adds,
 * and the delete writer (pg_iceberg_delete_writer.c), for the positions of
 * the rows an UPDATE or DELETE removes.  A changed row's ctid says which file
 * of the scan's list it came from and where in it; the list is the file index
 * map the scan hands over as the statement starts
 * (pg_iceberg_modify_set_files()), the same on every segment.
 *
 * When its part of the statement is done -- ExecutorFinish -- a segment
 * finishes both writers and tells the coordinator which files they wrote, in
 * a 'y' message on the connection the statement came in on.  That is the
 * message Cloudberry's own VACUUM and table statistics travel in; it is marked
 * ready, so it becomes a result of its own and nothing else sent on the
 * connection is merged into it.  ExecutorFinish, and not later: the statistics
 * of EXPLAIN ANALYZE are sent at the start of ExecutorEnd and are read from the
 * last result a segment returns, which a message sent after them would take
 * their place as.
 *
 * The coordinator collects the messages when it collects the statement's
 * results, and at its ExecutorEnd hands the files to the transaction's
 * tracker (pg_iceberg_tracker.c), which commits everything the transaction
 * wrote to a table as one snapshot when the transaction commits, checked
 * against what was committed since the version its changes read.  A
 * transaction that rolls back leaves the files it wrote behind, unreferenced.
 *
 * COPY is not covered: its rows reach the table through a different path,
 * whose results the coordinator does not look into, and it is refused.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/am_iceberg/pg_iceberg_modify.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/xact.h"
#include "cdb/cdbdisp.h"
#include "cdb/cdbdispatchresult.h"
#include "cdb/cdbvars.h"
#include "executor/executor.h"
#include "foreign/foreign.h"
#include "libpq/pqformat.h"
#include "parser/parsetree.h"
#include "miscadmin.h"
#include "tcop/dest.h"
#include "tcop/tcopprot.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/uuid.h"

#include "am_iceberg/pg_iceberg_dispatch.h"
#include "am_iceberg/pg_iceberg_modify.h"
#include "am_iceberg/pg_iceberg_partition.h"
#include "am_iceberg/pg_iceberg_scan.h"
#include "am_iceberg/pg_iceberg_schema.h"
#include "am_iceberg/pg_iceberg_tracker.h"
#include "am_iceberg/pg_iceberg_writer.h"
#include "iceberg_volume_fdw/iceberg_volume_option.h"
#include "meta/engine_builtin/builtin_catalog.h"
#include "meta/iceberg_meta_engine.h"

/*
 * What tells the coordinator's collector which results are ours: the command
 * tag and the extra type of the 'y' message.  The type is one Cloudberry's own
 * PGExtraType does not use; the tag guards against one it may use some day.
 */
#define ICEBERG_FILES_TAG		"ICEBERG FILES"
#define ICEBERG_FILES_VERSION	2

/* One table a statement writes, on one segment. */
typedef struct IcebergModifyDesc
{
	Oid			relid;
	int			nest_level;
	IcebergWriteDest dest;
	TupleDesc	tupdesc;
	int32	   *field_ids;
	IcebergPartitionSpec *spec; /* NULL when unpartitioned */

	IcebergDataWriter *data;	/* opened by the first row added */
	IcebergDeleteWriter *deletes;	/* opened by the first row removed */
	IcebergFileIndex *files;	/* what the deleted rows' ctids index */
} IcebergModifyDesc;

/*
 * Segment side: the tables active statements are writing, and the file index
 * maps their scans handed over.  Live in modify_context, under the
 * transaction, keyed by subtransaction nest_level so an inner subtransaction
 * abort drops only its own state without disturbing an enclosing statement.
 * Writers and builders are owned by their resource owners, which release them
 * -- discarding unfinished files -- when a statement fails.
 */
static MemoryContext modify_context = NULL;
static MemoryContext row_context = NULL;
static List *modify_descs = NIL;
static List *file_indexes = NIL;	/* IcebergFileIndex */

/* Coordinator side: files collected and not yet handed on, by table and level. */
typedef struct PendingTable
{
	Oid			relid;
	int			nest_level;
	List	   *files;			/* IcebergWrittenFile */
} PendingTable;

static MemoryContext pending_context = NULL;
static List *pending_tables = NIL;

static ExecutorFinish_hook_type prev_ExecutorFinish = NULL;
static ExecutorEnd_hook_type prev_ExecutorEnd = NULL;
static ProcessDispatchResult_hook_type prev_ProcessDispatchResult = NULL;

void
pg_iceberg_new_uuid(char *out)
{
	pg_uuid_t	uuid;
	int			i;
	char	   *p = out;

	if (!pg_strong_random(uuid.data, UUID_LEN))
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("could not generate random values")));
	uuid.data[6] = (uuid.data[6] & 0x0f) | 0x40;	/* version 4 */
	uuid.data[8] = (uuid.data[8] & 0x3f) | 0x80;	/* RFC 4122 variant */
	for (i = 0; i < UUID_LEN; i++)
	{
		if (i == 4 || i == 6 || i == 8 || i == 10)
			*p++ = '-';
		sprintf(p, "%02x", uuid.data[i]);
		p += 2;
	}
	*p = '\0';
}

DatalakeFileSystem
pg_iceberg_open_volume(const IcebergTableInfo *info, Oid owner, char **base)
{
	DatalakeLocation location;
	DatalakeFileSystem fs = NULL;
	IcebergVolumeOptions *volume;
	DlKeyValue *kv = NULL;
	int			nkv = 0;
	int			len;
	DlErrCode	rc;

	/*
	 * Resolve the volume metadata and base path before opening the filesystem
	 * handle so an error here cannot leak an open DatalakeFileSystem.
	 */
	volume = get_iceberg_volume_options(GetForeignServer(info->volume_srvid));
	len = strlen(volume->foreign_volume.base_path);
	while (len > 0 && volume->foreign_volume.base_path[len - 1] == '/')
		len--;
	*base = pnstrdup(volume->foreign_volume.base_path, len);

	iceberg_volume_resolve(info->volume_server_name, owner, &location, &kv, &nkv);
	rc = datalake_fs_open(&location, kv, nkv, &fs);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "open storage");
	return fs;
}

char *
pg_iceberg_dest_next_file(IcebergWriteDest *dest, const char *dir,
						  const char *suffix)
{
	MemoryContext oldcontext = MemoryContextSwitchTo(dest->context);
	char	   *path = psprintf("%s/%05d-%s-%05d%s.parquet", dir,
								Max(GpIdentity.segindex, 0), dest->run,
								++dest->nfiles_opened, suffix);

	MemoryContextSwitchTo(oldcontext);
	return path;
}

void
pg_iceberg_flush_batch(DlArrowBuilder builder, FormatWriter *writer)
{
	struct ArrowArray batch;
	DlErrCode	rc;

	rc = dl_arrow_builder_flush(builder, &batch);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "build batch");
	rc = writer->ops->write_batch(writer, &batch);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "write batch");
}

IcebergWrittenFile *
pg_iceberg_make_written_file(IcebergWriteDest *dest, const char *relative_path,
							 int64 file_size, int64 record_count, int content,
							 const char *partition_json)
{
	MemoryContext oldcontext = MemoryContextSwitchTo(dest->context);
	IcebergWrittenFile *file = palloc(sizeof(IcebergWrittenFile));

	file->path = psprintf("%s/%s", dest->base, relative_path);
	file->file_size = file_size;
	file->record_count = record_count;
	file->content = content;
	file->partition_json = (partition_json != NULL && partition_json[0] != '\0')
		? pstrdup(partition_json) : NULL;
	MemoryContextSwitchTo(oldcontext);
	return file;
}

/* ------------------------------------------------------------------------
 * Segment side
 * ------------------------------------------------------------------------
 */

/* Forget a statement's writes.  Its handles are released by their owners. */
static void
forget_modify_descs(void)
{
	ListCell   *lc;

	foreach(lc, modify_descs)
	{
		IcebergModifyDesc *desc = (IcebergModifyDesc *) lfirst(lc);

		/* Not resource-owned, and safe to close under a live writer. */
		datalake_fs_close(&desc->dest.fs);
	}
	modify_descs = NIL;
	file_indexes = NIL;
	if (modify_context != NULL)
		MemoryContextDelete(modify_context);
	modify_context = NULL;
	row_context = NULL;
}

static void
ensure_modify_context(void)
{
	if (modify_context == NULL)
	{
		modify_context = AllocSetContextCreate(TopTransactionContext,
											   "iceberg writes",
											   ALLOCSET_DEFAULT_SIZES);
		row_context = AllocSetContextCreate(modify_context,
											"iceberg row",
											ALLOCSET_DEFAULT_SIZES);
	}
}

void
pg_iceberg_modify_set_files(Oid relid, List *files, List *partitions)
{
	int			level = GetCurrentTransactionNestLevel();
	IcebergFileIndex *index = NULL;
	MemoryContext oldcontext;
	ListCell   *lc;
	int			i = 0;

	ensure_modify_context();
	oldcontext = MemoryContextSwitchTo(modify_context);
	foreach(lc, file_indexes)
	{
		IcebergFileIndex *cand = (IcebergFileIndex *) lfirst(lc);

		if (cand->relid == relid && cand->nest_level == level)
		{
			index = cand;
			break;
		}
	}
	if (index == NULL)
	{
		index = palloc0(sizeof(IcebergFileIndex));
		index->relid = relid;
		index->nest_level = level;
		file_indexes = lcons(index, file_indexes);
	}
	index->npaths = list_length(files);
	index->paths = palloc(Max(index->npaths, 1) * sizeof(char *));
	index->partitions = palloc0(Max(index->npaths, 1) * sizeof(char *));
	foreach(lc, files)
	{
		const char *partition = strVal(list_nth(partitions, i));

		index->paths[i] = pstrdup(strVal(lfirst(lc)));
		if (partition[0] != '\0')
			index->partitions[i] = pstrdup(partition);
		i++;
	}
	MemoryContextSwitchTo(oldcontext);
}

static void
refuse_utility_mode(void)
{
	if (Gp_role == GP_ROLE_UTILITY)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("iceberg: writing a lake table in utility mode is not supported")));
}

/* The table's desc for the current statement, made by the first row it writes. */
static IcebergModifyDesc *
modify_desc_for(Relation rel)
{
	int			level = GetCurrentTransactionNestLevel();
	IcebergModifyDesc *desc;
	IcebergTableInfo *info;
	MemoryContext oldcontext;
	ListCell   *lc;

	foreach(lc, modify_descs)
	{
		desc = (IcebergModifyDesc *) lfirst(lc);
		if (desc->relid == RelationGetRelid(rel) && desc->nest_level == level)
			return desc;
	}

	ensure_modify_context();
	oldcontext = MemoryContextSwitchTo(modify_context);

	info = pg_iceberg_get_table_info_rel(rel);
	if (!builtin_catalog_serves(info))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("iceberg: writing a table of catalog \"%s\" is not supported yet",
						info->catalog_name),
				 errdetail("Only tables of a Builtin catalog can be written.")));

	desc = palloc0(sizeof(IcebergModifyDesc));
	desc->relid = RelationGetRelid(rel);
	desc->nest_level = level;
	desc->tupdesc = CreateTupleDescCopy(RelationGetDescr(rel));
	desc->field_ids = pg_iceberg_field_ids(desc->tupdesc);
	desc->spec = pg_iceberg_partition_spec(info->opts->partition_by, desc->tupdesc);
	desc->dest.dir = psprintf("%s/data", builtin_catalog_table_dir(desc->relid, info));
	desc->dest.context = modify_context;
	desc->dest.row_context = row_context;
	pg_iceberg_new_uuid(desc->dest.run);

	/* Listed before anything that can fail holds a handle, so it is closed. */
	modify_descs = lappend(modify_descs, desc);
	desc->dest.fs = pg_iceberg_open_volume(info, rel->rd_rel->relowner,
										   &desc->dest.base);

	MemoryContextSwitchTo(oldcontext);
	return desc;
}

void
pg_iceberg_exec_insert(Relation rel, TupleTableSlot *slot)
{
	IcebergModifyDesc *desc;

	refuse_utility_mode();
	desc = modify_desc_for(rel);
	if (desc->data == NULL)
		desc->data = pg_iceberg_data_writer_open(&desc->dest, desc->tupdesc,
												 desc->field_ids, desc->spec);
	pg_iceberg_data_writer_write(desc->data, slot);
}

/*
 * A row the statement already changed -- a join that matched it twice -- is
 * left alone the second time, as a heap table leaves it: the executor takes
 * "modified by this command" as nothing to do.
 */
TM_Result
pg_iceberg_exec_delete(Relation rel, ItemPointer tid, CommandId cid,
					   TM_FailureData *tmfd)
{
	IcebergModifyDesc *desc;
	int			file;
	int64		pos;

	refuse_utility_mode();
	desc = modify_desc_for(rel);
	if (desc->deletes == NULL)
	{
		ListCell   *lc;

		foreach(lc, file_indexes)
		{
			IcebergFileIndex *cand = (IcebergFileIndex *) lfirst(lc);

			if (cand->relid == desc->relid && cand->nest_level <= desc->nest_level)
			{
				desc->files = cand;
				break;
			}
		}
		if (desc->files == NULL)
			elog(ERROR, "iceberg: no scan of table \"%s\" was given its files",
				 RelationGetRelationName(rel));
		desc->deletes = pg_iceberg_delete_writer_open(&desc->dest, desc->files);
	}

	if (!pg_iceberg_decode_tid(tid, &file, &pos) || file >= desc->files->npaths)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("iceberg: a row of table \"%s\" cannot be changed",
						RelationGetRelationName(rel)),
				 errdetail("Its position is not one a scan of the table could name: "
						   "a file has more than %lld rows, or the table more than %d files.",
						   (long long) ICEBERG_TID_MAX_POS, ICEBERG_TID_MAX_FILES)));

	if (!pg_iceberg_delete_writer_delete(desc->deletes, file, pos))
	{
		tmfd->ctid = *tid;
		tmfd->xmax = InvalidTransactionId;
		tmfd->cmax = cid;
		return TM_SelfModified;
	}
	return TM_Ok;
}

/* The old row's position goes to the delete writer, the new row to the data writer. */
TM_Result
pg_iceberg_exec_update(Relation rel, ItemPointer otid, TupleTableSlot *slot,
					   CommandId cid, TM_FailureData *tmfd)
{
	TM_Result	result = pg_iceberg_exec_delete(rel, otid, cid, tmfd);

	if (result == TM_Ok)
		pg_iceberg_exec_insert(rel, slot);
	return result;
}

/*
 * Finish the writers of every table the statement wrote, and say which files
 * they wrote: relid, then each file's path, size, row count, content and
 * partition.
 */
static bool
finish_modify_descs(List *descs, StringInfo payload)
{
	List	   *written = NIL;
	ListCell   *lc;
	ListCell   *lcw;
	int			ntables = 0;

	foreach(lc, descs)
	{
		IcebergModifyDesc *desc = (IcebergModifyDesc *) lfirst(lc);
		List	   *files = NIL;

		if (desc->data != NULL)
			files = list_concat(files, pg_iceberg_data_writer_finish(desc->data));
		if (desc->deletes != NULL)
			files = list_concat(files, pg_iceberg_delete_writer_finish(desc->deletes));
		written = lappend(written, files);
		if (files != NIL)
			ntables++;
	}

	pq_sendint32(payload, ICEBERG_FILES_VERSION);
	pq_sendint32(payload, ntables);
	forboth(lc, descs, lcw, written)
	{
		IcebergModifyDesc *desc = (IcebergModifyDesc *) lfirst(lc);
		List	   *files = (List *) lfirst(lcw);
		ListCell   *flc;

		if (files == NIL)
			continue;
		pq_sendint32(payload, desc->relid);
		pq_sendint32(payload, list_length(files));
		foreach(flc, files)
		{
			IcebergWrittenFile *file = (IcebergWrittenFile *) lfirst(flc);

			pq_sendstring(payload, file->path);
			pq_sendint64(payload, file->file_size);
			pq_sendint64(payload, file->record_count);
			pq_sendint32(payload, file->content);
			pq_sendstring(payload, file->partition_json ? file->partition_json : "");
		}
	}
	return ntables > 0;
}

/* ------------------------------------------------------------------------
 * Coordinator side
 * ------------------------------------------------------------------------
 */

static void
forget_pending(void)
{
	pending_tables = NIL;
	if (pending_context != NULL)
		MemoryContextDelete(pending_context);
	pending_context = NULL;
}

/* Add the files one 'y' message (or a local write) reports. */
static void
collect_files(const char *data, int len)
{
	StringInfoData msg;
	MemoryContext oldcontext;
	int			version;
	int			ntables;
	int			t;

	if (pending_context == NULL)
		pending_context = AllocSetContextCreate(TopTransactionContext,
												"iceberg pending commits",
												ALLOCSET_DEFAULT_SIZES);
	oldcontext = MemoryContextSwitchTo(pending_context);

	msg.data = (char *) data;
	msg.len = len;
	msg.maxlen = len;
	msg.cursor = 0;

	version = pq_getmsgint(&msg, 4);
	if (version != ICEBERG_FILES_VERSION)
		ereport(ERROR,
				(errcode(ERRCODE_PROTOCOL_VIOLATION),
				 errmsg("iceberg: a segment reported its files in format %d, expected %d",
						version, ICEBERG_FILES_VERSION)));
	ntables = pq_getmsgint(&msg, 4);
	for (t = 0; t < ntables; t++)
	{
		Oid			relid = pq_getmsgint(&msg, 4);
		int			nfiles = pq_getmsgint(&msg, 4);
		PendingTable *pending = NULL;
		ListCell   *lc;
		int			f;

		int			level = GetCurrentTransactionNestLevel();

		foreach(lc, pending_tables)
		{
			PendingTable *cand = (PendingTable *) lfirst(lc);

			if (cand->relid == relid && cand->nest_level == level)
			{
				pending = cand;
				break;
			}
		}
		if (pending == NULL)
		{
			pending = palloc0(sizeof(PendingTable));
			pending->relid = relid;
			pending->nest_level = level;
			pending_tables = lappend(pending_tables, pending);
		}
		for (f = 0; f < nfiles; f++)
		{
			IcebergWrittenFile *file = palloc(sizeof(IcebergWrittenFile));

			const char *partition;

			file->path = pstrdup(pq_getmsgstring(&msg));
			file->file_size = pq_getmsgint64(&msg);
			file->record_count = pq_getmsgint64(&msg);
			file->content = pq_getmsgint(&msg, 4);
			partition = pq_getmsgstring(&msg);
			file->partition_json = partition[0] == '\0' ? NULL : pstrdup(partition);
			pending->files = lappend(pending->files, file);
		}
	}
	if (msg.cursor != msg.len)
		ereport(ERROR,
				(errcode(ERRCODE_PROTOCOL_VIOLATION),
				 errmsg("iceberg: a segment's report of its files has trailing data")));

	MemoryContextSwitchTo(oldcontext);
}

/*
 * What the segments reported for one table is checked before it is handed
 * on.  A segment reports only the tables the statement writes (writes_of()),
 * and names each file it wrote once, so a report that breaks either rule is
 * not something to commit: it would put a file in the table's next version
 * twice, or files into a table the statement never wrote.
 */
static void
check_pending(const PendingTable *pending, PlannedStmt *planned)
{
	const char **paths;
	ListCell   *lc;
	bool		written = false;
	int			n = 0;
	int			i;

	foreach(lc, planned->resultRelations)
	{
		if (rt_fetch(lfirst_int(lc), planned->rtable)->relid == pending->relid)
		{
			written = true;
			break;
		}
	}
	if (!written)
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("iceberg: a segment reported files for relation %u, which the statement does not write",
						pending->relid)));

	paths = palloc(Max(list_length(pending->files), 1) * sizeof(char *));
	foreach(lc, pending->files)
		paths[n++] = ((IcebergWrittenFile *) lfirst(lc))->path;
	qsort(paths, n, sizeof(char *), pg_qsort_strcmp);
	for (i = 1; i < n; i++)
	{
		if (strcmp(paths[i - 1], paths[i]) == 0)
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("iceberg: file \"%s\" of table \"%s\" was reported twice by the statement's segments",
							paths[i], get_rel_name(pending->relid))));
	}
	pfree(paths);
}

/* Hand the files the statement wrote to the transaction's tracker. */
static void
track_pending(PlannedStmt *planned)
{
	int			level = GetCurrentTransactionNestLevel();
	List	   *tables = NIL;
	ListCell   *lc;

	foreach(lc, pending_tables)
	{
		PendingTable *pending = (PendingTable *) lfirst(lc);

		if (pending->nest_level >= level)
		{
			tables = lappend(tables, pending);
			pending_tables = foreach_delete_current(pending_tables, lc);
		}
	}
	foreach(lc, tables)
	{
		PendingTable *pending = (PendingTable *) lfirst(lc);
		MetaDataFile *files;
		ListCell   *flc;
		int			n = 0;

		check_pending(pending, planned);
		files = palloc(list_length(pending->files) * sizeof(MetaDataFile));
		foreach(flc, pending->files)
		{
			IcebergWrittenFile *file = (IcebergWrittenFile *) lfirst(flc);

			files[n].path = file->path;
			files[n].file_size = file->file_size;
			files[n].record_count = file->record_count;
			files[n].content = file->content;
			files[n].partition_json = file->partition_json;
			n++;
		}
		pg_iceberg_tracker_add(pending->relid, files, n);
		pfree(files);
	}
	if (pending_tables == NIL)
		forget_pending();
}

void
pg_iceberg_begin_modify(Relation rel, CmdType operation)
{
	IcebergTableInfo *info;
	const char *what = operation == CMD_INSERT ? "INSERT into" :
		operation == CMD_UPDATE ? "UPDATE of" : "DELETE from";
	uint64		needed = operation == CMD_INSERT ? DL_CAP_APPEND : DL_CAP_UPDATE;

	/*
	 * The coordinator initializes the whole plan before dispatching it, so
	 * this is where a write that could not be committed is refused, before
	 * any segment writes a file.
	 */
	if (Gp_role != GP_ROLE_DISPATCH ||
		(operation != CMD_INSERT && operation != CMD_UPDATE &&
		 operation != CMD_DELETE))
		return;

	info = pg_iceberg_get_table_info_rel(rel);

	/*
	 * Reading the version of a Builtin table refuses one another database
	 * created, this one being a copy of it, here rather than at the commit:
	 * before any segment writes a file into that database's table directory.
	 * A table of another catalog has no version here, and is refused below.
	 */
	{
		BuiltinHead head;

		(void) builtin_catalog_head(RelationGetRelid(rel), &head);
	}

	if (!builtin_catalog_serves(info))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("iceberg: %s a table of catalog \"%s\" is not supported yet",
						what, info->catalog_name),
				 errdetail("Only tables of a Builtin catalog can be written.")));
	if ((get_meta_engine()->capabilities & needed) == 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("iceberg: the metadata engine \"%s\" cannot %s a table",
						get_meta_engine()->name,
						operation == CMD_INSERT ? "append to" : "change the rows of")));
	pg_iceberg_free_table_info(info);
}

/* ------------------------------------------------------------------------
 * Hooks
 * ------------------------------------------------------------------------
 */

/*
 * The writes of the statement this is the end of: those to its result
 * relations.  A statement run inside another -- a function's query, say --
 * ends first, and the writes of the one around it are not its to finish.
 */
static List *
writes_of(QueryDesc *queryDesc)
{
	PlannedStmt *planned = queryDesc->plannedstmt;
	int			level = GetCurrentTransactionNestLevel();
	List	   *mine = NIL;
	ListCell   *lc;

	foreach(lc, modify_descs)
	{
		IcebergModifyDesc *desc = (IcebergModifyDesc *) lfirst(lc);
		ListCell   *rlc;

		if (desc->nest_level < level)
			continue;

		foreach(rlc, planned->resultRelations)
		{
			RangeTblEntry *rte = rt_fetch(lfirst_int(rlc), planned->rtable);

			if (rte->relid == desc->relid)
			{
				mine = lappend(mine, desc);
				break;
			}
		}
	}
	return mine;
}

static void
iceberg_ExecutorFinish(QueryDesc *queryDesc)
{
	PlannedStmt *planned = queryDesc->plannedstmt;
	int			level = GetCurrentTransactionNestLevel();
	StringInfoData payload;
	List	   *writes;
	ListCell   *lc;

	if (prev_ExecutorFinish)
		prev_ExecutorFinish(queryDesc);
	else
		standard_ExecutorFinish(queryDesc);

	if (modify_descs == NIL && file_indexes == NIL)
		return;
	writes = writes_of(queryDesc);

	initStringInfo(&payload);
	if (writes != NIL && finish_modify_descs(writes, &payload))
	{
		if (Gp_role == GP_ROLE_EXECUTE)
		{
			StringInfoData buf;

			if (whereToSendOutput != DestRemote)
				elog(ERROR, "iceberg: a segment has no coordinator to report its files to");

			pq_beginmessage(&buf, 'y');
			pq_sendstring(&buf, ICEBERG_FILES_TAG);
			pq_sendbyte(&buf, true);	/* a result of its own */
			pq_sendint32(&buf, ICEBERG_FILES_EXTRA_TYPE);
			pq_sendint32(&buf, payload.len);
			pq_sendbytes(&buf, payload.data, payload.len);
			pq_endmessage(&buf);
		}
		else
			collect_files(payload.data, payload.len);
	}
	pfree(payload.data);

	/* Done with: this statement's writes, and the file lists its changes named. */
	foreach(lc, writes)
	{
		IcebergModifyDesc *desc = (IcebergModifyDesc *) lfirst(lc);

		datalake_fs_close(&desc->dest.fs);
		modify_descs = list_delete_ptr(modify_descs, desc);
	}
	foreach(lc, planned->resultRelations)
	{
		RangeTblEntry *rte = rt_fetch(lfirst_int(lc), planned->rtable);
		ListCell   *tlc;

		foreach(tlc, file_indexes)
		{
			IcebergFileIndex *index = (IcebergFileIndex *) lfirst(tlc);

			if (index->relid == rte->relid && index->nest_level >= level)
			{
				file_indexes = foreach_delete_current(file_indexes, tlc);
				break;
			}
		}
	}
	if (modify_descs == NIL && file_indexes == NIL)
		forget_modify_descs();
}

static void
iceberg_ProcessDispatchResult(CdbDispatcherState *ds)
{
	if (prev_ProcessDispatchResult)
		prev_ProcessDispatchResult(ds);
	pg_iceberg_take_dispatch_extras(ds, ICEBERG_FILES_TAG, collect_files);
}

static void
iceberg_ExecutorEnd(QueryDesc *queryDesc)
{
	if (prev_ExecutorEnd)
		prev_ExecutorEnd(queryDesc);
	else
		standard_ExecutorEnd(queryDesc);

	if (pending_tables != NIL && Gp_role == GP_ROLE_DISPATCH)
		track_pending(queryDesc->plannedstmt);
}

static void
iceberg_modify_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PARALLEL_ABORT:
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_PARALLEL_COMMIT:
		case XACT_EVENT_PREPARE:
			/* The contexts go with the transaction. */
			forget_modify_descs();
			forget_pending();
			break;
		default:
			break;
	}
}

static void
iceberg_modify_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
							   SubTransactionId parentSubid, void *arg)
{
	int			level = GetCurrentTransactionNestLevel();
	ListCell   *lc;

	/*
	 * Scope cleanup to the aborting subtransaction's nest_level so an inner
	 * savepoint/EXCEPTION block cannot destroy an enclosing statement's open
	 * writers, file index maps, or pending file reports.  On subtransaction
	 * commit, any surviving entries are reassigned to the parent level.
	 */
	if (event == SUBXACT_EVENT_ABORT_SUB)
	{
		foreach(lc, modify_descs)
		{
			IcebergModifyDesc *desc = (IcebergModifyDesc *) lfirst(lc);

			if (desc->nest_level >= level)
			{
				datalake_fs_close(&desc->dest.fs);
				modify_descs = foreach_delete_current(modify_descs, lc);
			}
		}
		foreach(lc, file_indexes)
		{
			IcebergFileIndex *index = (IcebergFileIndex *) lfirst(lc);

			if (index->nest_level >= level)
				file_indexes = foreach_delete_current(file_indexes, lc);
		}
		if (modify_descs == NIL && file_indexes == NIL)
			forget_modify_descs();

		foreach(lc, pending_tables)
		{
			PendingTable *pending = (PendingTable *) lfirst(lc);

			if (pending->nest_level >= level)
				pending_tables = foreach_delete_current(pending_tables, lc);
		}
		if (pending_tables == NIL)
			forget_pending();
	}
	else if (event == SUBXACT_EVENT_COMMIT_SUB)
	{
		foreach(lc, modify_descs)
		{
			IcebergModifyDesc *desc = (IcebergModifyDesc *) lfirst(lc);

			if (desc->nest_level >= level)
				desc->nest_level = level - 1;
		}
		foreach(lc, file_indexes)
		{
			IcebergFileIndex *index = (IcebergFileIndex *) lfirst(lc);

			if (index->nest_level >= level)
				index->nest_level = level - 1;
		}
		foreach(lc, pending_tables)
		{
			PendingTable *pending = (PendingTable *) lfirst(lc);

			if (pending->nest_level >= level)
				pending->nest_level = level - 1;
		}
	}
}

void
pg_iceberg_modify_init(void)
{
	prev_ExecutorFinish = ExecutorFinish_hook;
	ExecutorFinish_hook = iceberg_ExecutorFinish;
	prev_ExecutorEnd = ExecutorEnd_hook;
	ExecutorEnd_hook = iceberg_ExecutorEnd;
	prev_ProcessDispatchResult = ProcessDispatchResult_hook;
	ProcessDispatchResult_hook = iceberg_ProcessDispatchResult;
	RegisterXactCallback(iceberg_modify_xact_callback, NULL);
	RegisterSubXactCallback(iceberg_modify_subxact_callback, NULL);
	pg_iceberg_tracker_init();
}
