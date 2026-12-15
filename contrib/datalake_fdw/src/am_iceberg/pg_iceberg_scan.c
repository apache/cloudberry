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
 * pg_iceberg_scan.c
 *	  Reading lake tables: a custom scan over the data files of a version.
 *
 * The planner plans a lake table like any table and gets a SeqScan; the
 * planner hook replaces each with an "Iceberg Scan".  Which files to read is
 * not decided then, because a plan can be kept and run again after the table
 * has changed: at each execution the coordinator reads the table's current
 * version -- its own, inside a transaction that wrote it -- asks the engine
 * for that version's files, and puts the list in the plan it dispatches.
 * Every segment executing the scan takes its share of the list by position,
 * and reads its files.
 *
 * Columns are matched to a file's by Iceberg field id, and only the ones the
 * query uses are read.  Nothing is filtered by the files' statistics yet; the
 * query's conditions are evaluated on every row.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/am_iceberg/pg_iceberg_scan.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/htup_details.h"
#include "access/relation.h"
#include "access/sysattr.h"
#include "catalog/pg_class.h"
#include "cdb/cdbvars.h"
#include "executor/executor.h"
#include "executor/execUtils.h"
#include "commands/trigger.h"
#include "nodes/extensible.h"
#include "nodes/nodeFuncs.h"
#include "nodes/pg_list.h"
#include "optimizer/optimizer.h"
#include "optimizer/planner.h"
#include "parser/parsetree.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/syscache.h"

#include "am_iceberg/pg_iceberg_ddl.h"
#include "am_iceberg/pg_iceberg_options.h"
#include "am_iceberg/pg_iceberg_reject.h"
#include "am_iceberg/pg_iceberg_scan.h"
#include "am_iceberg/pg_iceberg_schema.h"
#include "am_iceberg/pg_iceberg_tracker.h"
#include "am_iceberg/pg_iceberg_modify.h"
#include "common/dl_err.h"
#include "format/arrow_decode.h"
#include "format/format.h"
#include "meta/engine_builtin/builtin_catalog.h"
#include "meta/iceberg_meta_engine.h"

#define ICEBERG_SCAN_NAME "Iceberg Scan"

/*
 * What the coordinator puts in a scan's custom_private: the version's files.
 * A flat list of strings, which every plan serialization carries.
 */
#define SCAN_PRIVATE_FILES			0

typedef struct IcebergScanState
{
	CustomScanState css;

	bool		planned;		/* whether the coordinator listed the files */

	/* The plan's list of files, whole. */
	List	   *all_files;

	/* This segment's share of the files, as positions in all_files. */
	int		   *mine;
	int			nmine;
	int			next_mine;

	/* The file being read, as a position in all_files. */
	int			file;

	/* Which columns are read, and as which field ids. */
	int			nproject;
	int		   *project_attno;	/* 0-based attribute index */
	int32	   *project_field_id;

	/* Opened on the first row. */
	DatalakeFileSystem fs;
	char	   *base;
	FormatReader *reader;
	struct ArrowArray batch;
	struct ArrowSchema schema;
	int64		row;
	MemoryContext row_context;
} IcebergScanState;

static Node *iceberg_create_scan_state(CustomScan *cscan);
static void iceberg_begin_scan(CustomScanState *node, EState *estate, int eflags);
static TupleTableSlot *iceberg_exec_scan(CustomScanState *node);
static void iceberg_end_scan(CustomScanState *node);
static void iceberg_rescan(CustomScanState *node);

static const CustomScanMethods iceberg_scan_methods = {
	.CustomName = ICEBERG_SCAN_NAME,
	.CreateCustomScanState = iceberg_create_scan_state,
};

static const CustomExecMethods iceberg_exec_methods = {
	.CustomName = ICEBERG_SCAN_NAME,
	.BeginCustomScan = iceberg_begin_scan,
	.ExecCustomScan = iceberg_exec_scan,
	.EndCustomScan = iceberg_end_scan,
	.ReScanCustomScan = iceberg_rescan,
};

static planner_hook_type prev_planner = NULL;
static ExecutorStart_hook_type prev_ExecutorStart = NULL;

/*
 * Every Iceberg Scan and ModifyTable under a plan, wherever a plan can hold
 * another: the child pointers every node has, and the lists of the nodes that
 * have more.
 */
typedef void (*ScanVisitor) (CustomScan *cscan, void *arg);
typedef void (*ModifyVisitor) (ModifyTable *mt, void *arg);

static Plan *walk_plan(Plan *plan, List *rtable, ScanVisitor visit,
					   ModifyVisitor visit_modify, void *arg);

static void
walk_plan_list(List *plans, List *rtable, ScanVisitor visit,
			   ModifyVisitor visit_modify, void *arg)
{
	ListCell   *lc;

	foreach(lc, plans)
		lfirst(lc) = walk_plan((Plan *) lfirst(lc), rtable, visit,
							   visit_modify, arg);
}

static bool
is_lake_relation(Oid relid)
{
	Oid			amoid = pg_iceberg_am_oid();
	HeapTuple	tuple;
	bool		is_lake = false;

	if (!OidIsValid(amoid))
		return false;

	tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
	if (HeapTupleIsValid(tuple))
	{
		Form_pg_class rd = (Form_pg_class) GETSTRUCT(tuple);

		is_lake = (rd->relkind == RELKIND_RELATION && rd->relam == amoid);
		ReleaseSysCache(tuple);
	}
	return is_lake;
}

/*
 * Without visitors, every SeqScan of a lake table becomes an Iceberg Scan in
 * place and TidScan/TidRangeScan on a lake table is refused; with visitors,
 * each Iceberg Scan and ModifyTable is handed to them.
 */
static Plan *
walk_plan(Plan *plan, List *rtable, ScanVisitor visit,
		  ModifyVisitor visit_modify, void *arg)
{
	if (plan == NULL)
		return NULL;

	plan->lefttree = walk_plan(plan->lefttree, rtable, visit, visit_modify, arg);
	plan->righttree = walk_plan(plan->righttree, rtable, visit, visit_modify, arg);

	switch (nodeTag(plan))
	{
		case T_Append:
			walk_plan_list(((Append *) plan)->appendplans, rtable, visit,
						   visit_modify, arg);
			break;
		case T_MergeAppend:
			walk_plan_list(((MergeAppend *) plan)->mergeplans, rtable, visit,
						   visit_modify, arg);
			break;
		case T_Sequence:
			walk_plan_list(((Sequence *) plan)->subplans, rtable, visit,
						   visit_modify, arg);
			break;
		case T_BitmapAnd:
			walk_plan_list(((BitmapAnd *) plan)->bitmapplans, rtable, visit,
						   visit_modify, arg);
			break;
		case T_BitmapOr:
			walk_plan_list(((BitmapOr *) plan)->bitmapplans, rtable, visit,
						   visit_modify, arg);
			break;
		case T_SubqueryScan:
			((SubqueryScan *) plan)->subplan =
				walk_plan(((SubqueryScan *) plan)->subplan, rtable, visit,
						  visit_modify, arg);
			break;
		case T_CustomScan:
			{
				CustomScan *cscan = (CustomScan *) plan;

				walk_plan_list(cscan->custom_plans, rtable, visit,
							   visit_modify, arg);
				if (visit != NULL && cscan->methods == &iceberg_scan_methods)
					visit(cscan, arg);
			}
			break;
		case T_ModifyTable:
			if (visit_modify != NULL)
				visit_modify((ModifyTable *) plan, arg);
			break;
		case T_TidScan:
		case T_TidRangeScan:
			if (visit == NULL && visit_modify == NULL)
			{
				RangeTblEntry *rte = rt_fetch(((Scan *) plan)->scanrelid, rtable);

				if (rte->rtekind == RTE_RELATION && is_lake_relation(rte->relid))
					pg_iceberg_not_supported("TID scan");
			}
			break;
		case T_SeqScan:
			{
				SeqScan    *seq = (SeqScan *) plan;
				RangeTblEntry *rte;
				CustomScan *cscan;

				if (visit != NULL || visit_modify != NULL)
					break;
				rte = rt_fetch(seq->scan.scanrelid, rtable);
				if (rte->rtekind != RTE_RELATION || !is_lake_relation(rte->relid))
					break;

				cscan = makeNode(CustomScan);
				cscan->scan = seq->scan;
				cscan->scan.plan.type = T_CustomScan;
				cscan->methods = &iceberg_scan_methods;
				if (arg != NULL)
					*(bool *) arg = true;
				return (Plan *) cscan;
			}
		default:
			break;
	}
	return plan;
}

static void
walk_statement(PlannedStmt *stmt, ScanVisitor visit,
			   ModifyVisitor visit_modify, void *arg)
{
	stmt->planTree = walk_plan(stmt->planTree, stmt->rtable, visit,
							   visit_modify, arg);
	walk_plan_list(stmt->subplans, stmt->rtable, visit, visit_modify, arg);
}

/* ------------------------------------------------------------------------
 * Planning
 * ------------------------------------------------------------------------
 */

static PlannedStmt *
iceberg_planner(Query *parse, const char *query_string, int cursorOptions,
				ParamListInfo boundParams, OptimizerOptions *optimizer_options)
{
	PlannedStmt *result;

	if (prev_planner)
		result = prev_planner(parse, query_string, cursorOptions, boundParams,
							  optimizer_options);
	else
		result = standard_planner(parse, query_string, cursorOptions,
								  boundParams, optimizer_options);

	if (result->commandType != CMD_UTILITY)
	{
		bool		replaced = false;

		walk_statement(result, NULL, NULL, &replaced);
		if (replaced)
		{
			/*
			 * Iceberg Scans distribute files across slice->segments in
			 * my_share().  Direct dispatch (e.g. WHERE gp_segment_id = N)
			 * shrinks slice->segments to [N] and would make that single
			 * segment read every file in the table.
			 */
			int			i;

			for (i = 0; i < result->numSlices; i++)
			{
				result->slices[i].directDispatch.isDirectDispatch = false;
				result->slices[i].directDispatch.contentIds = NIL;
			}
		}
	}
	return result;
}

/* ------------------------------------------------------------------------
 * Listing the files, on the coordinator
 * ------------------------------------------------------------------------
 */

typedef struct ListedTable
{
	Oid			relid;
	List	   *files;			/* String: absolute URIs */
} ListedTable;

/*
 * The files of the version the statement reads -- the table's current one,
 * with what the transaction has written to it.
 */
static void
list_files(ListedTable *table)
{
	Relation	rel = relation_open(table->relid, AccessShareLock);
	IcebergTableInfo *info = pg_iceberg_get_table_info_rel(rel);
	const IcebergMetaEngine *engine = get_meta_engine();
	MetaFragmentIter *iter = NULL;
	char	   *version;
	MetaCtx		ctx;
	DlErrCode	rc;

	if (!builtin_catalog_serves(info))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("iceberg: reading a table of catalog \"%s\" is not supported yet",
						info->catalog_name),
				 errdetail("Only tables of a Builtin catalog can be read.")));
	table->files = NIL;

	version = pg_iceberg_tracker_version(table->relid);
	if (version == NULL)
	{
		relation_close(rel, NoLock);
		return;
	}

	builtin_catalog_version_ctx(info, rel->rd_rel->relowner, version, &ctx);
	rc = meta_engine_get_fragment(engine, &ctx, version, &iter);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "get_fragment");

	PG_TRY();
	{
		for (;;)
		{
			MetaFragmentBatch *batch;
			int			i;

			rc = meta_engine_fragment_iter_next_batch(engine, iter, &batch);
			if (rc != DL_OK)
				dl_error_report(ERROR, rc, "get_fragment");
			if (batch == NULL)
				break;

			for (i = 0; i < batch->nfragments; i++)
			{
				MetaFragment *fragment = &batch->fragments[i];

				table->files = lappend(table->files,
									   makeString(pstrdup(fragment->path)));
			}
		}
	}
	PG_FINALLY();
	{
		meta_engine_fragment_iter_close(engine, iter);
	}
	PG_END_TRY();

	relation_close(rel, NoLock);
}

typedef struct LakeModifyTarget
{
	Oid			relid;
	CmdType		operation;
} LakeModifyTarget;

typedef struct FillContext
{
	List	   *rtable;
	List	   *targets;		/* LakeModifyTarget: every lake ModifyTable */
	List	   *listed;			/* ListedTable: each table is listed once */
	bool		found;
} FillContext;

static void
note_scan(CustomScan *cscan, void *arg)
{
	((FillContext *) arg)->found = true;
}

static void
note_modify(ModifyTable *mt, void *arg)
{
	FillContext *context = (FillContext *) arg;
	ListCell   *lc;

	foreach(lc, mt->resultRelations)
	{
		RangeTblEntry *rte = rt_fetch(lfirst_int(lc), context->rtable);

		if (rte->rtekind == RTE_RELATION && is_lake_relation(rte->relid))
		{
			LakeModifyTarget *target = palloc(sizeof(LakeModifyTarget));

			target->relid = rte->relid;
			target->operation = mt->operation;
			context->targets = lappend(context->targets, target);
		}
	}
}

static void
fill_scan(CustomScan *cscan, void *arg)
{
	FillContext *context = (FillContext *) arg;
	Oid			relid = rt_fetch(cscan->scan.scanrelid, context->rtable)->relid;
	ListedTable *table = NULL;
	ListCell   *lc;

	foreach(lc, context->listed)
	{
		if (((ListedTable *) lfirst(lc))->relid == relid)
		{
			table = (ListedTable *) lfirst(lc);
			break;
		}
	}
	if (table == NULL)
	{
		table = palloc(sizeof(ListedTable));
		table->relid = relid;
		list_files(table);
		context->listed = lappend(context->listed, table);
	}
	cscan->custom_private = list_make1(table->files);
}

/*
 * What INSERT, UPDATE, DELETE and MERGE cannot do to a lake table yet,
 * refused before anything is listed, locked, or written.  Inspects every
 * ModifyTable node so writable CTEs are checked identically to top-level DML.
 */
static void
refuse_changes(List *targets)
{
	ListCell   *lc;

	foreach(lc, targets)
	{
		LakeModifyTarget *target = (LakeModifyTarget *) lfirst(lc);
		Relation	rel;
		TriggerDesc *trigdesc;

		if (target->operation == CMD_MERGE)
			pg_iceberg_not_supported("MERGE");
		if (target->operation == CMD_UPDATE || target->operation == CMD_DELETE)
			pg_iceberg_not_supported(target->operation == CMD_UPDATE ? "UPDATE" : "DELETE");

		rel = relation_open(target->relid, NoLock);
		trigdesc = rel->trigdesc;
		if (trigdesc != NULL)
		{
			/*
			 * AFTER INSERT row triggers re-fetch the inserted row by ctid,
			 * which is not supported on a lake table.
			 */
			if (target->operation == CMD_INSERT && trigdesc->trig_insert_after_row)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("iceberg: INSERT into table \"%s\", which has AFTER INSERT row triggers, is not supported",
								RelationGetRelationName(rel))));
		}
		relation_close(rel, NoLock);
	}
}

/* Row locks a query asks of a lake table, which has no rows to lock. */
static void
refuse_row_marks(PlannedStmt *planned)
{
	ListCell   *lc;

	foreach(lc, planned->rowMarks)
	{
		PlanRowMark *mark = (PlanRowMark *) lfirst(lc);
		RangeTblEntry *rte = rt_fetch(mark->rti, planned->rtable);

		if (mark->markType != ROW_MARK_REFERENCE && mark->markType != ROW_MARK_COPY &&
			rte->rtekind == RTE_RELATION && is_lake_relation(rte->relid))
			pg_iceberg_not_supported("SELECT ... FOR UPDATE or FOR SHARE");
	}
}

/*
 * The coordinator lists each scanned table's files into the plan before it is
 * dispatched -- into a copy of it, because the plan may be a cached one and
 * the list is good for this execution only.
 */
static void
iceberg_ExecutorStart(QueryDesc *queryDesc, int eflags)
{
	PlannedStmt *planned = queryDesc->plannedstmt;
	FillContext context = {0};
	ListCell   *lc;

	if (planned->commandType != CMD_UTILITY)
	{
		context.rtable = planned->rtable;
		walk_statement(planned, note_scan, note_modify, &context);
	}

	if (Gp_role != GP_ROLE_EXECUTE && (context.found || context.targets != NIL))
	{
		/*
		 * Check SQL table permissions before any lake-table metadata RPC,
		 * lock acquisition, or lake-specific rejection error.
		 */
		ExecCheckPermissions(planned->rtable, planned->permInfos, true);
		refuse_changes(context.targets);
		refuse_row_marks(planned);
	}

	if (Gp_role != GP_ROLE_EXECUTE &&
		(eflags & EXEC_FLAG_EXPLAIN_ONLY) == 0 &&
		planned->commandType != CMD_UTILITY)
	{
		/* One node's view of the files would be no view at all. */
		if (context.found && Gp_role == GP_ROLE_UTILITY)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("iceberg: reading a lake table in utility mode is not supported")));

		foreach(lc, context.targets)
		{
			LakeModifyTarget *target = (LakeModifyTarget *) lfirst(lc);
			Relation	rel = relation_open(target->relid, NoLock);

			/* What could not be committed is refused before anything is locked. */
			pg_iceberg_begin_modify(rel, target->operation);
			relation_close(rel, NoLock);
		}

		if (context.found)
		{
			PlannedStmt *stmt = copyObject(planned);

			context.rtable = stmt->rtable;
			walk_statement(stmt, fill_scan, NULL, &context);
			queryDesc->plannedstmt = stmt;
		}
	}

	if (prev_ExecutorStart)
		prev_ExecutorStart(queryDesc, eflags);
	else
		standard_ExecutorStart(queryDesc, eflags);
}

/* ------------------------------------------------------------------------
 * Execution
 * ------------------------------------------------------------------------
 */

static Node *
iceberg_create_scan_state(CustomScan *cscan)
{
	IcebergScanState *state = palloc0(sizeof(IcebergScanState));

	NodeSetTag(state, T_CustomScanState);
	state->css.methods = &iceberg_exec_methods;
	return (Node *) state;
}

/* Release the batch and the reader; safe to repeat. */
static void
release_reader(IcebergScanState *state)
{
	if (state->batch.release != NULL)
		state->batch.release(&state->batch);
	if (state->schema.release != NULL)
		state->schema.release(&state->schema);
	if (state->reader != NULL)
		state->reader->ops->close(&state->reader);
	state->row = 0;
}

/*
 * Runs when the query's memory goes, which an error does not skip: the
 * volume's handle is not the resource owner's, and the batch is Arrow's.
 */
static void
release_scan_callback(void *arg)
{
	IcebergScanState *state = (IcebergScanState *) arg;

	release_reader(state);
	datalake_fs_close(&state->fs);
}

/*
 * This segment's files, as positions in the plan's list: every one, unless the
 * scan is one of several running its slice, in which case the list is dealt
 * out by position.
 */
static void
my_share(IcebergScanState *state, EState *estate)
{
	ExecSlice  *slice = NULL;
	int			nfiles = list_length(state->all_files);
	int			nworkers = 1;
	int			me = 0;
	int			i;

	if (Gp_role == GP_ROLE_EXECUTE)
		slice = getCurrentSlice(estate, LocallyExecutingSliceIndex(estate));
	if (slice != NULL && list_length(slice->segments) > 1)
	{
		nworkers = list_length(slice->segments);
		me = -1;
		for (i = 0; i < nworkers; i++)
		{
			if (list_nth_int(slice->segments, i) == GpIdentity.segindex)
				me = i;
		}
		if (me < 0)
			elog(ERROR, "segment %d is not one of the segments executing this scan",
				 GpIdentity.segindex);
	}

	state->mine = palloc(Max(nfiles, 1) * sizeof(int));
	state->nmine = 0;
	for (i = 0; i < nfiles; i++)
	{
		if (i % nworkers == me)
			state->mine[state->nmine++] = i;
	}
}

static void
iceberg_begin_scan(CustomScanState *node, EState *estate, int eflags)
{
	IcebergScanState *state = (IcebergScanState *) node;
	CustomScan *cscan = (CustomScan *) node->ss.ps.plan;
	Relation	rel = node->ss.ss_currentRelation;
	TupleDesc	tupdesc = RelationGetDescr(rel);
	int32	   *field_ids = pg_iceberg_field_ids(tupdesc);
	Bitmapset  *attrs = NULL;
	Index		scanrelid = cscan->scan.scanrelid;
	MemoryContextCallback *callback;
	bool		whole_row;
	int			i;

	if (cscan->custom_private != NIL)
	{
		state->planned = true;
		state->all_files = (List *) list_nth(cscan->custom_private, SCAN_PRIVATE_FILES);
		my_share(state, estate);
	}
	state->next_mine = 0;
	state->file = -1;

	/* The columns the query refers to; a whole-row reference needs them all. */
	pull_varattnos((Node *) cscan->scan.plan.targetlist, scanrelid, &attrs);
	pull_varattnos((Node *) cscan->scan.plan.qual, scanrelid, &attrs);
	whole_row = bms_is_member(0 - FirstLowInvalidHeapAttributeNumber, attrs);

	state->project_attno = palloc(Max(tupdesc->natts, 1) * sizeof(int));
	state->project_field_id = palloc(Max(tupdesc->natts, 1) * sizeof(int32));
	for (i = 0; i < tupdesc->natts; i++)
	{
		if (TupleDescAttr(tupdesc, i)->attisdropped)
			continue;
		if (whole_row ||
			bms_is_member(i + 1 - FirstLowInvalidHeapAttributeNumber, attrs))
		{
			state->project_attno[state->nproject] = i;
			state->project_field_id[state->nproject] = field_ids[i];
			state->nproject++;
		}
	}

	/*
	 * A query that reads no column -- count(*) -- still needs the rows, and a
	 * batch of no columns cannot say how many there are.  The first column
	 * stands in.
	 */
	for (i = 0; state->nproject == 0 && i < tupdesc->natts; i++)
	{
		if (!TupleDescAttr(tupdesc, i)->attisdropped)
		{
			state->project_attno[0] = i;
			state->project_field_id[0] = field_ids[i];
			state->nproject = 1;
		}
	}

	state->row_context = AllocSetContextCreate(estate->es_query_cxt,
											   "iceberg scan row",
											   ALLOCSET_DEFAULT_SIZES);
	callback = MemoryContextAlloc(estate->es_query_cxt, sizeof(*callback));
	callback->func = release_scan_callback;
	callback->arg = state;
	MemoryContextRegisterResetCallback(estate->es_query_cxt, callback);
}

/* The volume, mounted on first use; and a URI of it as a path in the mount. */
static const char *
path_in_volume(IcebergScanState *state, const char *uri)
{
	Relation	rel = state->css.ss.ss_currentRelation;
	size_t		baselen;

	if (state->fs == NULL)
	{
		MemoryContext oldcontext =
			MemoryContextSwitchTo(state->css.ss.ps.state->es_query_cxt);
		IcebergTableInfo *info = pg_iceberg_get_table_info_rel(rel);

		state->fs = pg_iceberg_open_volume(info, rel->rd_rel->relowner,
										   &state->base);
		MemoryContextSwitchTo(oldcontext);
	}

	baselen = strlen(state->base);
	if (strncmp(uri, state->base, baselen) != 0 || uri[baselen] != '/')
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("iceberg: file \"%s\" of table \"%s\" is not in the table's volume",
						uri, RelationGetRelationName(rel))));
	return uri + baselen + 1;
}

static FormatReader *
open_parquet(IcebergScanState *state, const char *uri, const int32 *field_ids,
			 int nfields)
{
	const FormatRoutine *routine = GetFormatRoutine("parquet");
	Fragment	fragment = {0};
	ProjectionSet projection;
	FormatReader *reader = NULL;
	DlErrCode	rc;

	if (routine == NULL)
		dl_error_report(ERROR, DL_ERR_NOT_SUPPORTED, "look up file format");

	fragment.path = path_in_volume(state, uri);
	fragment.fs = state->fs;
	projection.field_ids = (int32 *) field_ids;
	projection.nfields = nfields;

	rc = routine->open_reader(&fragment, &projection, NULL, &reader);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "open table file");
	return reader;
}

static bool
open_next_file(IcebergScanState *state)
{
	if (state->next_mine >= state->nmine)
		return false;

	state->file = state->mine[state->next_mine++];
	state->reader = open_parquet(state, strVal(list_nth(state->all_files, state->file)),
								 state->project_field_id, state->nproject);
	return true;
}

/* The next batch with rows in it, or false at the end of the scan. */
static bool
next_batch(IcebergScanState *state)
{
	Relation	rel = state->css.ss.ss_currentRelation;
	TupleDesc	tupdesc = RelationGetDescr(rel);

	for (;;)
	{
		bool		eof;
		DlErrCode	rc;
		int			k;

		if (state->batch.release != NULL)
			state->batch.release(&state->batch);
		if (state->schema.release != NULL)
			state->schema.release(&state->schema);

		if (state->reader == NULL && !open_next_file(state))
			return false;

		CHECK_FOR_INTERRUPTS();
		rc = state->reader->ops->next_batch(state->reader, &state->batch,
											&state->schema, &eof);
		if (rc != DL_OK)
			dl_error_report(ERROR, rc, "read data file");
		if (eof)
		{
			state->reader->ops->close(&state->reader);
			continue;
		}

		if (state->schema.n_children != state->nproject)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("iceberg: a data file of table \"%s\" returned %lld columns, expected %d",
							RelationGetRelationName(rel),
							(long long) state->schema.n_children,
							state->nproject)));
		for (k = 0; k < state->nproject; k++)
		{
			Form_pg_attribute attr = TupleDescAttr(tupdesc, state->project_attno[k]);

			rc = dl_arrow_decode_check(state->schema.children[k],
									   attr->atttypid, attr->atttypmod);
			if (rc != DL_OK)
				dl_error_report(ERROR, rc, "check column");
		}

		state->row = 0;
		if (state->batch.length > 0)
			return true;
	}
}

static TupleTableSlot *
iceberg_next(ScanState *node)
{
	IcebergScanState *state = (IcebergScanState *) node;
	TupleTableSlot *slot = node->ss_ScanTupleSlot;
	TupleDesc	tupdesc = slot->tts_tupleDescriptor;
	MemoryContext oldcontext;
	int			k;

	/* What the previous row was decoded into is no longer anyone's. */
	MemoryContextReset(state->row_context);
	ExecClearTuple(slot);

	if (state->batch.release == NULL || state->row >= state->batch.length)
	{
		if (!next_batch(state))
			return slot;
	}

	memset(slot->tts_isnull, true, tupdesc->natts * sizeof(bool));
	oldcontext = MemoryContextSwitchTo(state->row_context);
	for (k = 0; k < state->nproject; k++)
	{
		int			attno = state->project_attno[k];
		DlErrCode	rc;

		rc = dl_arrow_decode_value(state->schema.children[k],
								   state->batch.children[k], state->row,
								   TupleDescAttr(tupdesc, attno)->atttypid,
								   TupleDescAttr(tupdesc, attno)->atttypmod,
								   &slot->tts_values[attno],
								   &slot->tts_isnull[attno]);
		if (rc != DL_OK)
			dl_error_report(ERROR, rc, "decode value");
		if (!slot->tts_isnull[attno] &&
			TupleDescAttr(tupdesc, attno)->atttypid == TIMEOID)
			pg_iceberg_check_time(DatumGetTimeADT(slot->tts_values[attno]),
								  RelationGetRelationName(node->ss_currentRelation));
	}
	MemoryContextSwitchTo(oldcontext);

	slot->tts_tableOid = RelationGetRelid(node->ss_currentRelation);
	ExecStoreVirtualTuple(slot);
	state->row++;
	return slot;
}

static bool
iceberg_recheck(ScanState *node, TupleTableSlot *slot)
{
	return true;
}

static TupleTableSlot *
iceberg_exec_scan(CustomScanState *node)
{
	IcebergScanState *state = (IcebergScanState *) node;

	if (!state->planned)
		elog(ERROR, "iceberg: the scan of \"%s\" was not given the table's files",
			 RelationGetRelationName(node->ss.ss_currentRelation));

	return ExecScan(&node->ss, (ExecScanAccessMtd) iceberg_next,
					(ExecScanRecheckMtd) iceberg_recheck);
}

static void
iceberg_end_scan(CustomScanState *node)
{
	release_scan_callback(node);
}

static void
iceberg_rescan(CustomScanState *node)
{
	IcebergScanState *state = (IcebergScanState *) node;

	release_reader(state);
	state->next_mine = 0;
	state->file = -1;
	ExecScanReScan(&node->ss);
}

void
pg_iceberg_scan_init(void)
{
	RegisterCustomScanMethods(&iceberg_scan_methods);

	prev_planner = planner_hook;
	planner_hook = iceberg_planner;
	prev_ExecutorStart = ExecutorStart_hook;
	ExecutorStart_hook = iceberg_ExecutorStart;
}
