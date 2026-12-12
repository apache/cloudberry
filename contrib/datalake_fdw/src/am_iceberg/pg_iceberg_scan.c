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
 * Rows an UPDATE or DELETE removed are named by position delete files, which
 * the engine lists with the files they apply to.  A segment reads the ones
 * that apply to its files once, keeps the positions for its own files, and
 * skips those rows.  Each row's ctid says which file of the list it came from
 * and where in it (pg_iceberg_encode_tid()), which is what an UPDATE or DELETE
 * writes a position delete for.
 *
 * An UPDATE is planned with every non-dropped column assigned, the ones it
 * does not change (including stored generated columns) to themselves.  The
 * executor otherwise fetches the old row by ctid to fill columns the plan
 * omits, which a lake table cannot do; carried in the plan, the old row is
 * never needed, and ExecComputeStoredGenerated still recomputes generated
 * columns whose inputs changed.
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
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "nodes/pg_list.h"
#include "optimizer/optimizer.h"
#include "optimizer/planner.h"
#include "parser/parsetree.h"
#include "catalog/pg_type.h"
#include "utils/builtins.h"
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
 * What the coordinator puts in a scan's custom_private: the version's files,
 * for each the delete files that apply -- file i's are
 * delete_indexes[delete_offsets[i] .. delete_offsets[i + 1]), positions in
 * delete_paths -- and each file's partition, "" when it has none.  Flat lists
 * of strings and integers, which every plan serialization carries.
 */
#define SCAN_PRIVATE_FILES			0
#define SCAN_PRIVATE_DELETE_OFFSETS	1
#define SCAN_PRIVATE_DELETE_INDEXES	2
#define SCAN_PRIVATE_DELETE_PATHS	3
#define SCAN_PRIVATE_PARTITIONS		4

/* The rows of one of this segment's files that delete files removed. */
typedef struct FileDeletes
{
	int64	   *pos;
	int			n;
	int			cap;
	bool		sorted;
} FileDeletes;

/* One of this segment's files, for finding it by path. */
typedef struct MineByPath
{
	const char *path;
	int			mine;			/* its position in IcebergScanState.mine */
} MineByPath;

typedef struct IcebergScanState
{
	CustomScanState css;

	bool		planned;		/* whether the coordinator listed the files */

	/* The plan's lists, whole: what a ctid's file number indexes. */
	List	   *all_files;
	List	   *delete_offsets;
	List	   *delete_indexes;
	List	   *delete_paths;

	/* This segment's share of the files, as positions in all_files. */
	int		   *mine;
	int			nmine;
	int			next_mine;

	/* The deleted rows of each of this segment's files, read on demand. */
	FileDeletes *file_deletes;
	bool	   *delete_loaded;	/* by position in delete_paths */

	/*
	 * The files of this segment each delete file applies to, as positions in
	 * `mine`: delete file d's are delete_targets[delete_targets_start[d] ..
	 * delete_targets_start[d + 1]).
	 */
	int		   *delete_targets_start;
	int		   *delete_targets;

	/* The file being read, as a position in all_files, and the next row's in it. */
	int			file;
	int64		file_pos;
	FileDeletes *deleted;		/* its deleted rows, ascending */
	int			next_deleted;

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

/*
 * Gives an UPDATE of a lake table an assignment for every non-dropped column,
 * including stored generated columns, assigning unchanged ones to themselves
 * so the plan carries the whole row (see the head of this file).  The rewriter
 * has put the assignments in column order, ahead of any junk entry, and the
 * new ones keep that order.  ExecComputeStoredGenerated still recomputes any
 * generated column whose inputs changed, while unchanged generated columns
 * keep their stored values instead of becoming NULL.  The columns the user
 * named are what the privilege check looks at, and those are kept apart, in
 * the range table entry, so the new assignments ask nothing more of the user
 * than reading the row did.
 */
static void
assign_every_column(Query *parse)
{
	RangeTblEntry *rte;
	Relation	rel;
	TupleDesc	tupdesc;
	List	   *assignments = NIL;
	ListCell   *lc;
	int			attno;

	foreach(lc, parse->cteList)
	{
		CommonTableExpr *cte = (CommonTableExpr *) lfirst(lc);

		if (IsA(cte->ctequery, Query))
			assign_every_column((Query *) cte->ctequery);
	}

	if (parse->commandType != CMD_UPDATE || parse->resultRelation == 0)
		return;
	rte = rt_fetch(parse->resultRelation, parse->rtable);
	if (rte->rtekind != RTE_RELATION || !is_lake_relation(rte->relid))
		return;

	rel = relation_open(rte->relid, NoLock);
	tupdesc = RelationGetDescr(rel);
	for (attno = 1; attno <= tupdesc->natts; attno++)
	{
		Form_pg_attribute attr = TupleDescAttr(tupdesc, attno - 1);
		TargetEntry *assigned = NULL;

		foreach(lc, parse->targetList)
		{
			TargetEntry *te = (TargetEntry *) lfirst(lc);

			if (!te->resjunk && te->resno == attno)
				assigned = te;
		}
		if (assigned == NULL && !attr->attisdropped)
			assigned = makeTargetEntry((Expr *) makeVar(parse->resultRelation, attno,
														attr->atttypid, attr->atttypmod,
														attr->attcollation, 0),
									   attno, pstrdup(NameStr(attr->attname)), false);
		if (assigned != NULL)
			assignments = lappend(assignments, assigned);
	}
	foreach(lc, parse->targetList)
	{
		TargetEntry *te = (TargetEntry *) lfirst(lc);

		if (te->resjunk)
			assignments = lappend(assignments, te);
	}
	parse->targetList = assignments;
	relation_close(rel, NoLock);
}

static PlannedStmt *
iceberg_planner(Query *parse, const char *query_string, int cursorOptions,
				ParamListInfo boundParams, OptimizerOptions *optimizer_options)
{
	PlannedStmt *result;

	assign_every_column(parse);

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
	bool		changing;		/* whether the statement changes its rows */
	List	   *files;			/* String: absolute URIs */
	List	   *delete_offsets; /* Integer; see SCAN_PRIVATE_DELETE_OFFSETS */
	List	   *delete_indexes; /* Integer */
	List	   *delete_paths;	/* String */
	List	   *partitions;		/* String: each file's partition_json, or "" */
} ListedTable;

/*
 * The files of the version the statement reads -- the table's current one,
 * with what the transaction has written to it -- and the delete files of each.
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
	table->partitions = NIL;
	table->delete_offsets = list_make1_int(0);
	table->delete_indexes = NIL;
	table->delete_paths = NIL;

	version = pg_iceberg_tracker_version(table->relid, table->changing);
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
			int			first_path = list_length(table->delete_paths);
			int			i;

			rc = meta_engine_fragment_iter_next_batch(engine, iter, &batch);
			if (rc != DL_OK)
				dl_error_report(ERROR, rc, "get_fragment");
			if (batch == NULL)
				break;

			/* A batch numbers its delete files from 0; the plan, across batches. */
			for (i = 0; i < batch->ndelete_paths; i++)
				table->delete_paths = lappend(table->delete_paths,
											  makeString(pstrdup(batch->delete_paths[i])));
			for (i = 0; i < batch->nfragments; i++)
			{
				MetaFragment *fragment = &batch->fragments[i];
				int			d;

				table->files = lappend(table->files,
									   makeString(pstrdup(fragment->path)));
				table->partitions = lappend(table->partitions,
											makeString(pstrdup(fragment->partition_json != NULL
															   ? fragment->partition_json : "")));
				for (d = 0; d < fragment->ndeletes; d++)
					table->delete_indexes = lappend_int(table->delete_indexes,
														first_path + fragment->deletes[d]);
				table->delete_offsets = lappend_int(table->delete_offsets,
													list_length(table->delete_indexes));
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
	bool		has_returning;
} LakeModifyTarget;

typedef struct FillContext
{
	List	   *rtable;
	List	   *targets;		/* LakeModifyTarget: every lake ModifyTable */
	List	   *changed;		/* Oids of lake tables with UPDATE/DELETE */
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
			target->has_returning = (mt->returningLists != NIL);
			context->targets = lappend(context->targets, target);

			if (mt->operation == CMD_UPDATE || mt->operation == CMD_DELETE)
				context->changed = list_append_unique_oid(context->changed,
														  rte->relid);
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
		table->changing = list_member_oid(context->changed, relid);
		list_files(table);
		context->listed = lappend(context->listed, table);
	}

	/*
	 * Every scan of a table in the statement gets the same lists: an UPDATE
	 * or DELETE looks a ctid's file up in whichever scan it finds.
	 */
	cscan->custom_private = list_make5(table->files, table->delete_offsets,
									   table->delete_indexes, table->delete_paths,
									   table->partitions);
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

		/*
		 * RETURNING after a DELETE returns the row as it was, which the
		 * executor fetches by ctid; a lake table cannot.  An UPDATE's
		 * RETURNING is the new row, which the plan carries whole.
		 */
		if (target->operation == CMD_DELETE && target->has_returning)
			pg_iceberg_not_supported("DELETE ... RETURNING");

		rel = relation_open(target->relid, NoLock);
		trigdesc = rel->trigdesc;
		if (trigdesc != NULL)
		{
			/*
			 * Row triggers on UPDATE/DELETE read the old row by ctid, and
			 * AFTER INSERT row triggers re-fetch the inserted row by ctid;
			 * neither is supported on a lake table.
			 */
			if (target->operation == CMD_INSERT && trigdesc->trig_insert_after_row)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("iceberg: INSERT into table \"%s\", which has AFTER INSERT row triggers, is not supported",
								RelationGetRelationName(rel))));
			if (target->operation == CMD_UPDATE &&
				(trigdesc->trig_update_before_row || trigdesc->trig_update_after_row))
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("iceberg: UPDATE of table \"%s\", which has row triggers, is not supported",
								RelationGetRelationName(rel))));
			if (target->operation == CMD_DELETE &&
				(trigdesc->trig_delete_before_row || trigdesc->trig_delete_after_row))
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("iceberg: DELETE of table \"%s\", which has row triggers, is not supported",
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

typedef struct FindFiles
{
	List	   *rtable;
	Oid			relid;
	List	   *files;
	List	   *partitions;
	bool		found;
} FindFiles;

static void
find_files(CustomScan *cscan, void *arg)
{
	FindFiles  *find = (FindFiles *) arg;

	if (!find->found && cscan->custom_private != NIL &&
		rt_fetch(cscan->scan.scanrelid, find->rtable)->relid == find->relid)
	{
		find->files = (List *) list_nth(cscan->custom_private, SCAN_PRIVATE_FILES);
		find->partitions = (List *) list_nth(cscan->custom_private,
											 SCAN_PRIVATE_PARTITIONS);
		find->found = true;
	}
}

/*
 * The coordinator lists each scanned table's files into the plan before it is
 * dispatched -- into a copy of it, because the plan may be a cached one and
 * the list is good for this execution only.
 *
 * An UPDATE or DELETE locks the version of each table it changes as it lists
 * it (pg_iceberg_tracker_version()): the one it reads is then the one its
 * commit is made on, and another writer waits for this transaction instead of
 * committing in between and making it fail.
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

	/*
	 * A segment that writes a changed row's position delete names the row's
	 * file, which it looks up in the list the row's ctid indexes.
	 */
	if (Gp_role == GP_ROLE_EXECUTE)
	{
		foreach(lc, context.changed)
		{
			FindFiles	find = {0};

			find.rtable = planned->rtable;
			find.relid = lfirst_oid(lc);
			walk_statement(planned, find_files, NULL, &find);
			pg_iceberg_modify_set_files(find.relid, find.files, find.partitions);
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

static int
compare_by_path(const void *a, const void *b)
{
	return strcmp(((const MineByPath *) a)->path, ((const MineByPath *) b)->path);
}

/*
 * For each delete file, the files of this segment the plan applies it to:
 * those whose delete_indexes name it.  Only they get its rows.  A row names
 * its data file by path, and a path alone can name a file the delete file
 * does not apply to -- one added under that path again after the file the
 * row deleted from was removed, and newer than the delete file.
 */
static void
index_delete_targets(IcebergScanState *state)
{
	int			ndeletes = list_length(state->delete_paths);
	int		   *start = palloc0((ndeletes + 1) * sizeof(int));
	int		   *next = palloc(Max(ndeletes, 1) * sizeof(int));
	int			i;
	int			d;

	/* How many files each delete file applies to, then where they start. */
	for (i = 0; i < state->nmine; i++)
	{
		int			file = state->mine[i];
		int			last = list_nth_int(state->delete_offsets, file + 1);

		for (d = list_nth_int(state->delete_offsets, file); d < last; d++)
			start[list_nth_int(state->delete_indexes, d) + 1]++;
	}
	for (d = 0; d < ndeletes; d++)
		start[d + 1] += start[d];

	state->delete_targets = palloc(Max(start[ndeletes], 1) * sizeof(int));
	memcpy(next, start, ndeletes * sizeof(int));
	for (i = 0; i < state->nmine; i++)
	{
		int			file = state->mine[i];
		int			last = list_nth_int(state->delete_offsets, file + 1);

		for (d = list_nth_int(state->delete_offsets, file); d < last; d++)
			state->delete_targets[next[list_nth_int(state->delete_indexes, d)]++] = i;
	}
	pfree(next);
	state->delete_targets_start = start;
}

static FileDeletes *
deletes_by_path(IcebergScanState *state, const MineByPath *targets,
				int ntargets, const char *path)
{
	MineByPath	key = {path, 0};
	MineByPath *found = bsearch(&key, targets, ntargets, sizeof(MineByPath),
								compare_by_path);

	return found == NULL ? NULL : &state->file_deletes[found->mine];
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
		state->delete_offsets = (List *) list_nth(cscan->custom_private,
												  SCAN_PRIVATE_DELETE_OFFSETS);
		state->delete_indexes = (List *) list_nth(cscan->custom_private,
												  SCAN_PRIVATE_DELETE_INDEXES);
		state->delete_paths = (List *) list_nth(cscan->custom_private,
												SCAN_PRIVATE_DELETE_PATHS);
		my_share(state, estate);
		index_delete_targets(state);
		state->file_deletes = palloc0(Max(state->nmine, 1) * sizeof(FileDeletes));
		state->delete_loaded = palloc0(Max(list_length(state->delete_paths), 1) *
									   sizeof(bool));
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

/*
 * Read one position delete file, keeping the rows it deletes from the files
 * of this segment it applies to, found by path.  A delete file may name files
 * of other segments too, files of no version this scan reads, or a path one
 * of this segment's files has without the delete file applying to it; those
 * rows are not this scan's to skip.
 */
static void
load_delete_file(IcebergScanState *state, int index)
{
	static const int32 field_ids[2] = {ICEBERG_DELETE_FILE_PATH_ID,
	ICEBERG_DELETE_POS_ID};
	const char *uri = strVal(list_nth(state->delete_paths, index));
	int			first = state->delete_targets_start[index];
	int			ntargets = state->delete_targets_start[index + 1] - first;
	MineByPath *targets;
	FormatReader *reader;
	struct ArrowArray batch = {0};
	struct ArrowSchema schema = {0};
	MemoryContext oldcontext;
	int			i;

	targets = MemoryContextAlloc(state->css.ss.ps.state->es_query_cxt,
								 Max(ntargets, 1) * sizeof(MineByPath));
	for (i = 0; i < ntargets; i++)
	{
		targets[i].mine = state->delete_targets[first + i];
		targets[i].path = strVal(list_nth(state->all_files,
										  state->mine[targets[i].mine]));
	}
	qsort(targets, ntargets, sizeof(MineByPath), compare_by_path);

	reader = open_parquet(state, uri, field_ids, 2);

	PG_TRY();
	{
		for (;;)
		{
			bool		eof;
			DlErrCode	rc;
			int64		row;

			CHECK_FOR_INTERRUPTS();
			rc = reader->ops->next_batch(reader, &batch, &schema, &eof);
			if (rc != DL_OK)
				dl_error_report(ERROR, rc, "read delete file");
			if (eof)
				break;
			if (schema.n_children != 2 ||
				dl_arrow_decode_check(schema.children[0], TEXTOID, -1) != DL_OK ||
				dl_arrow_decode_check(schema.children[1], INT8OID, -1) != DL_OK)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("iceberg: \"%s\" is not a position delete file", uri)));

			for (row = 0; row < batch.length; row++)
			{
				Datum		path;
				Datum		pos;
				bool		path_null;
				bool		pos_null;
				FileDeletes *deletes;

				oldcontext = MemoryContextSwitchTo(state->row_context);
				if ((rc = dl_arrow_decode_value(schema.children[0], batch.children[0], row,
												TEXTOID, -1, &path, &path_null)) != DL_OK ||
					(rc = dl_arrow_decode_value(schema.children[1], batch.children[1], row,
												INT8OID, -1, &pos, &pos_null)) != DL_OK)
					dl_error_report(ERROR, rc, "decode delete row");
				if (path_null || pos_null)
					ereport(ERROR,
							(errcode(ERRCODE_DATA_CORRUPTED),
							 errmsg("iceberg: position delete file \"%s\" has a null in a row",
									uri)));
				deletes = deletes_by_path(state, targets, ntargets,
										  text_to_cstring(DatumGetTextPP(path)));
				MemoryContextSwitchTo(oldcontext);
				MemoryContextReset(state->row_context);

				if (deletes == NULL)
					continue;
				if (deletes->n == deletes->cap)
				{
					deletes->cap = Max(deletes->cap * 2, 64);
					deletes->pos = deletes->pos == NULL
						? MemoryContextAlloc(state->css.ss.ps.state->es_query_cxt,
											 deletes->cap * sizeof(int64))
						: repalloc_huge(deletes->pos, deletes->cap * sizeof(int64));
				}
				deletes->pos[deletes->n++] = DatumGetInt64(pos);
				deletes->sorted = false;
			}
			batch.release(&batch);
			schema.release(&schema);
		}
	}
	PG_FINALLY();
	{
		if (batch.release != NULL)
			batch.release(&batch);
		if (schema.release != NULL)
			schema.release(&schema);
		reader->ops->close(&reader);
	}
	PG_END_TRY();
	pfree(targets);
}

static int
compare_int64(const void *a, const void *b)
{
	int64		x = *(const int64 *) a;
	int64		y = *(const int64 *) b;

	return x < y ? -1 : x > y ? 1 : 0;
}

/* The rows of file `file` its delete files remove, ascending. */
static FileDeletes *
deletes_of(IcebergScanState *state, int mine)
{
	int			file = state->mine[mine];
	int			first = list_nth_int(state->delete_offsets, file);
	int			last = list_nth_int(state->delete_offsets, file + 1);
	FileDeletes *deletes = &state->file_deletes[mine];
	int			i;

	for (i = first; i < last; i++)
	{
		int			index = list_nth_int(state->delete_indexes, i);

		if (!state->delete_loaded[index])
		{
			load_delete_file(state, index);
			state->delete_loaded[index] = true;
		}
	}

	if (!deletes->sorted && deletes->n > 0)
	{
		int			n = 1;

		qsort(deletes->pos, deletes->n, sizeof(int64), compare_int64);
		for (i = 1; i < deletes->n; i++)
		{
			if (deletes->pos[i] != deletes->pos[n - 1])
				deletes->pos[n++] = deletes->pos[i];
		}
		deletes->n = n;
	}
	deletes->sorted = true;
	return deletes;
}

static bool
open_next_file(IcebergScanState *state)
{
	if (state->next_mine >= state->nmine)
		return false;

	state->deleted = deletes_of(state, state->next_mine);
	state->next_deleted = 0;
	state->file = state->mine[state->next_mine++];
	state->file_pos = 0;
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

	/* Past the rows a delete file removed, which are not decoded at all. */
	for (;;)
	{
		FileDeletes *deleted;

		if (state->batch.release == NULL || state->row >= state->batch.length)
		{
			if (!next_batch(state))
				return slot;
		}

		deleted = state->deleted;
		while (state->next_deleted < deleted->n &&
			   deleted->pos[state->next_deleted] < state->file_pos)
			state->next_deleted++;
		if (state->next_deleted < deleted->n &&
			deleted->pos[state->next_deleted] == state->file_pos)
		{
			state->row++;
			state->file_pos++;
			continue;
		}
		break;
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
	pg_iceberg_encode_tid(&slot->tts_tid, state->file, state->file_pos);
	state->row++;
	state->file_pos++;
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
