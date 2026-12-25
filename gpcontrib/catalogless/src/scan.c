/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "postgres.h"
#include "catalogless.h"
#include "access/heaptoast.h"
#include "cdb/cdbpathlocus.h"
#include "cdb/cdbvars.h"
#include "executor/executor.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/cost.h"
#include "optimizer/optimizer.h"
#include "optimizer/pathnode.h"
#include "optimizer/planmain.h"
#include "optimizer/restrictinfo.h"
#include "parser/parsetree.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"

/* Both scans identify the result by name and virtual id. */
typedef struct CataloglessState
{
	CustomScanState css;
	TempResultStream *store;
	TempResultEntry *entry;
	TupleTableSlot *whole_row;
	StringInfoData buffer;		/* aligned and reused until the next scan call */
	bool		finished;
} CataloglessState;

static void read_begin(CustomScanState *, EState *, int);
static TupleTableSlot *read_exec(CustomScanState *);
static void read_end(CustomScanState *);
static void read_rescan(CustomScanState *);
static void write_begin(CustomScanState *, EState *, int);
static TupleTableSlot *write_exec(CustomScanState *);
static void write_end(CustomScanState *);
static void write_rescan(CustomScanState *);
static Node *read_state(CustomScan *);
static Node *write_state(CustomScan *);
static Plan *read_plan(PlannerInfo *, RelOptInfo *, CustomPath *, List *, List *, List *);
static const CustomScanMethods read_methods = {CATALOGLESS_READ_NODE, read_state};
static const CustomScanMethods write_methods = {CATALOGLESS_WRITE_NODE, write_state};
static const CustomPathMethods read_path_methods = {.CustomName = CATALOGLESS_READ_NODE,.PlanCustomPath = read_plan};
static const CustomExecMethods read_exec_methods = {
	.CustomName = CATALOGLESS_READ_NODE,.BeginCustomScan = read_begin,
	.ExecCustomScan = read_exec,.EndCustomScan = read_end,.ReScanCustomScan = read_rescan
};
static const CustomExecMethods write_exec_methods = {
	.CustomName = CATALOGLESS_WRITE_NODE,.BeginCustomScan = write_begin,
	.ExecCustomScan = write_exec,.EndCustomScan = write_end,.ReScanCustomScan = write_rescan
};

void
CataloglessRegisterScanMethods(void)
{
	RegisterCustomScanMethods(&read_methods);
	RegisterCustomScanMethods(&write_methods);
}

static Node *
read_state(CustomScan *plan)
{
	CataloglessState *state = palloc0(sizeof(*state));

	NodeSetTag(state, T_CustomScanState);
	state->css.methods = &read_exec_methods;
	state->css.slotOps = intVal(lfourth(plan->custom_private)) ?
		&TTSOpsVirtual : &TTSOpsMinimalTuple;
	return (Node *) state;
}

static Node *
write_state(CustomScan *plan)
{
	CataloglessState *state = palloc0(sizeof(*state));

	NodeSetTag(state, T_CustomScanState);
	state->css.methods = &write_exec_methods;
	return (Node *) state;
}

static void
read_cleanup(void *arg)
{
	CataloglessState *state = arg;

	if (state->store)
	{
		TempResultCloseReader(state->store);
		state->store = NULL;
	}
}

static void
read_begin(CustomScanState *css, EState *estate, int eflags)
{
	CustomScan *plan = (CustomScan *) css->ss.ps.plan;
	CataloglessState *state = (CataloglessState *) css;
	MemoryContextCallback *callback = MemoryContextAlloc(estate->es_query_cxt, sizeof(*callback));

	initStringInfo(&state->buffer);
	if (intVal(lfourth(plan->custom_private)))
	{
		TupleDesc	scan_desc = css->ss.ss_ScanTupleSlot->tts_tupleDescriptor;
		TupleDesc	row_desc = CreateTemplateTupleDesc(scan_desc->natts - 1);
		int			i;

		for (i = 1; i <= row_desc->natts; i++)
			TupleDescCopyEntry(row_desc, i, scan_desc, i);
		state->whole_row = ExecInitExtraTupleSlot(estate, BlessTupleDesc(row_desc),
													 &TTSOpsMinimalTuple);
	}
	if (Gp_role != GP_ROLE_EXECUTE)
		TempResultLookupId(strVal(linitial(plan->custom_private)), intVal(lsecond(plan->custom_private)));
	callback->func = read_cleanup;
	callback->arg = css;
	MemoryContextRegisterResetCallback(estate->es_query_cxt, callback);
}

/* The length word belongs to the tuple itself. */
static inline MinimalTuple
read_row(CataloglessState *state)
{
	uint32		len;
	MinimalTuple tuple;

	TempResultRead(state->store, &len, sizeof(len));
	if (!len)
		return NULL;
	if (len < SizeofMinimalTupleHeader || len >= MaxAllocSize)
		elog(ERROR, "invalid catalogless tuple length %u", len);
	enlargeStringInfo(&state->buffer, len);
	tuple = (MinimalTuple) state->buffer.data;
	tuple->t_len = len;
	TempResultRead(state->store, (char *) tuple + sizeof(len), len - sizeof(len));
	return tuple;
}

static TupleTableSlot *
read_next(ScanState *ss)
{
	CataloglessState *state = (CataloglessState *) ss;
	CustomScan *plan = (CustomScan *) ss->ps.plan;
	TupleTableSlot *slot = ss->ss_ScanTupleSlot;
	MinimalTuple tuple;

	Assert(ScanDirectionIsForward(ss->ps.state->es_direction));
	ExecClearTuple(slot);
	if (state->finished || !boolVal(lthird(plan->custom_private)))
		return slot;
	if (!state->store)
		state->store = TempResultOpenReader(intVal(lsecond(plan->custom_private)));
	tuple = read_row(state);
	if (!tuple)
	{
		state->finished = true;
		return slot;
	}
	if (!state->whole_row)
		return ExecStoreMinimalTuple(tuple, slot, false);

	/* The extra virtual column holds a composite Datum for this scan cycle. */
	{
		TupleTableSlot *row = state->whole_row;
		int			natts = row->tts_tupleDescriptor->natts;
		MemoryContext old;

		ExecStoreMinimalTuple(tuple, row, false);
		slot_getallattrs(row);
		memcpy(slot->tts_values, row->tts_values, natts * sizeof(Datum));
		memcpy(slot->tts_isnull, row->tts_isnull, natts * sizeof(bool));
		old = MemoryContextSwitchTo(ss->ps.ps_ExprContext->ecxt_per_tuple_memory);
		slot->tts_values[natts] = ExecFetchSlotHeapTupleDatum(row);
		MemoryContextSwitchTo(old);
		slot->tts_isnull[natts] = false;
		ExecClearTuple(row);
		return ExecStoreVirtualTuple(slot);
	}
}

static bool
read_recheck(ScanState *ss, TupleTableSlot *slot)
{
	return true;
}

static TupleTableSlot *
read_exec(CustomScanState *css)
{
	return ExecScan(&css->ss, read_next, read_recheck);
}

static void
read_end(CustomScanState *css)
{
	read_cleanup(css);
}

static void
read_rescan(CustomScanState *css)
{
	CataloglessState *state = (CataloglessState *) css;

	read_cleanup(state);
	state->finished = false;
	ExecScanReScan(&css->ss);
}

static CustomScan *
make_reader(TempResultEntry *entry, Index rti, Var *whole_row)
{
	CustomScan *scan = makeNode(CustomScan);
	int			i;

	scan->methods = &read_methods;
	scan->flags = CUSTOMPATH_SUPPORT_PROJECTION;
	scan->custom_private = list_make4(makeString(pstrdup(entry->name)),
									  makeInteger(entry->vid), makeBoolean(entry->rowcount > 0),
									  makeInteger(whole_row != NULL));
	/* scanrelid zero prevents ExecCustomScan from opening a catalog relation. */
	for (i = 0; i < entry->tupdesc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(entry->tupdesc, i);

		scan->custom_scan_tlist = lappend(scan->custom_scan_tlist,
										  makeTargetEntry((Expr *) makeVar(rti, i + 1, att->atttypid,
																		   att->atttypmod, att->attcollation, 0), i + 1,
														  pstrdup(NameStr(att->attname)), false));
	}
	if (whole_row)
		scan->custom_scan_tlist = lappend(scan->custom_scan_tlist,
										  makeTargetEntry((Expr *) copyObject(whole_row), i + 1, NULL, false));
	return scan;
}

static Plan *
read_plan(PlannerInfo *root, RelOptInfo *rel, CustomPath *path,
		  List *tlist, List *clauses, List *children)
{
	RangeTblEntry *rte = planner_rt_fetch(rel->relid, root);
	TempResultEntry *entry = CataloglessRTEEntry(rte);
	CustomScan *scan;
	List	   *quals = extract_actual_clauses(clauses, false);
	List	   *vars = pull_var_clause((Node *) list_make3(tlist, quals, rel->reltarget->exprs),
									   PVC_RECURSE_AGGREGATES | PVC_RECURSE_PLACEHOLDERS);
	ListCell   *lc;
	Var		   *whole_row = NULL;

	foreach(lc, vars)
	{
		Var		   *var = lfirst(lc);

		if (IsA(var, Var) && var->varno == rel->relid && var->varattno == 0)
			whole_row = var;
	}
	scan = make_reader(entry, rel->relid, whole_row);
	scan->scan.plan.targetlist = tlist;
	scan->scan.plan.qual = quals;
	list_free(vars);
	return (Plan *) scan;
}

void
CataloglessSetRelPathlist(PlannerInfo *root, RelOptInfo *rel, Index rti, RangeTblEntry *rte)
{
	TempResultEntry *entry;
	CustomPath *path;
	GpPolicy   *policy;

	if (catalogless_prev_pathlist)
		catalogless_prev_pathlist(root, rel, rti, rte);
	entry = CataloglessRTEEntry(rte);
	if (!entry || IS_DUMMY_REL(rel))
		return;
	policy = entry->policy;

	/*
	 * The marker is EXECUTE ON ANY. Once we replace the function path
	 * with a distributed scan, apply correlated filters above the Motion
	 * where the outer query's parameters are available.
	 */
	if (!GpPolicyIsEntry(policy))
	{
		List	   *local = NIL;
		ListCell   *lc;

		foreach(lc, rel->baserestrictinfo)
		{
			RestrictInfo *restriction = lfirst_node(RestrictInfo, lc);

			if (restriction->contain_outer_query_references)
			{
				List	   *vars = pull_var_clause((Node *) restriction->clause,
												   PVC_RECURSE_AGGREGATES | PVC_RECURSE_PLACEHOLDERS);

				add_vars_to_targetlist_x(root, vars, rel->relids, true);
				list_free(vars);
				rel->upperrestrictinfo = lappend(rel->upperrestrictinfo, restriction);
			}
			else
				local = lappend(local, restriction);
		}
		rel->baserestrictinfo = local;
	}
	rel->tuples = Max((double) entry->rowcount, 1.0);
	set_baserel_size_estimates(root, rel);
	path = makeNode(CustomPath);
	path->path.pathtype = T_CustomScan;
	path->path.parent = rel;
	path->path.pathtarget = rel->reltarget;
	path->path.param_info = get_baserel_parampathinfo(root, rel, rel->lateral_relids);
	path->path.rows = path->path.param_info ? path->path.param_info->ppi_rows : rel->rows;
	path->path.startup_cost = rel->baserestrictcost.startup;
	path->path.total_cost = path->path.startup_cost +
		(cpu_tuple_cost + rel->baserestrictcost.per_tuple) * rel->tuples;
	path->path.rescannable = true;
	path->path.sameslice_relids = rel->relids;
	if (GpPolicyIsReplicated(policy))
		CdbPathLocus_MakeSegmentGeneral(&path->path.locus, policy->numsegments);
	else if (GpPolicyIsEntry(policy))
		CdbPathLocus_MakeEntry(&path->path.locus);
	else if (policy->nattrs == 0)
		CdbPathLocus_MakeStrewn(&path->path.locus, policy->numsegments, 0);
	else
	{
		List	   *exprs = NIL,
				   *families = NIL,
				   *refs = NIL;
		int			i;

		for (i = 0; i < policy->nattrs; i++)
		{
			int			attno = policy->attrs[i];
			Form_pg_attribute att = TupleDescAttr(entry->tupdesc, attno - 1);

			exprs = lappend(exprs, makeVar(rti, attno, att->atttypid, att->atttypmod, att->attcollation, 0));
			families = lappend_oid(families, get_opclass_family(policy->opclasses[i]));
			refs = lappend_int(refs, 0);
		}
		path->path.locus = cdbpathlocus_from_exprs(root, rel, exprs, families, refs, policy->numsegments, 0);
	}
	if (GpPolicyIsPartitioned(policy))
	{
		path->path.rows /= policy->numsegments;
		path->path.total_cost /= policy->numsegments;
	}
	path->flags = CUSTOMPATH_SUPPORT_PROJECTION;
	path->methods = &read_path_methods;
	rel->pathlist = NIL;
	rel->partial_pathlist = NIL;
	add_path(rel, (Path *) path, root);
}

CustomScan *
CataloglessMakeWriter(Plan *child, TempResultEntry *entry)
{
	CustomScan *scan = makeNode(CustomScan);

	scan->methods = &write_methods;
	scan->custom_plans = list_make1(child);
	scan->custom_private = list_make5(makeString(pstrdup(entry->name)),
									  makeInteger(entry->vid),
									  CataloglessPackDesc(entry->tupdesc),
									  CataloglessPackPolicy(entry->policy),
									  makeInteger(entry->oncommit));
	scan->scan.plan.flow = copyObject(child->flow);
	return scan;
}

static void
write_begin(CustomScanState *css, EState *estate, int eflags)
{
	CustomScan *plan = (CustomScan *) css->ss.ps.plan;
	PlanState  *child = ExecInitNode(linitial(plan->custom_plans), estate, eflags);

	css->custom_ps = list_make1(child);
}

/* The stored row must survive changes to the source table and its TOAST data. */
static void
write_row(CataloglessState *state, TupleTableSlot *slot)
{
	TupleDesc	desc = state->entry->tupdesc;
	bool		should_free;
	MinimalTuple tuple = ExecFetchSlotMinimalTuple(slot, &should_free);

	if (HeapTupleHeaderHasExternal(tuple) || HeapTupleHeaderGetNatts(tuple) != desc->natts)
	{
		HeapTuple	flat;

		if (should_free)
			heap_free_minimal_tuple(tuple);
		slot_getallattrs(slot);
		flat = toast_build_flattened_tuple(desc, slot->tts_values, slot->tts_isnull);
		tuple = minimal_tuple_from_heap_tuple(flat);
		heap_freetuple(flat);
		should_free = true;
	}
	TempResultWriteTuple(state->store, tuple);
	if (should_free)
		heap_free_minimal_tuple(tuple);
}

static TupleTableSlot *
write_exec(CustomScanState *css)
{
	CataloglessState *state = (CataloglessState *) css;
	CustomScan *plan = (CustomScan *) css->ss.ps.plan;
	List	   *data = plan->custom_private;
	PlanState  *child = linitial(css->custom_ps);
	TupleTableSlot *slot;
	uint64		count = 0;

	if (state->finished)
		return NULL;
	if (Gp_role == GP_ROLE_DISPATCH)
		elog(ERROR, "catalogless writer unexpectedly executed on coordinator");
	if (Gp_role == GP_ROLE_UTILITY)
	{
		/* The utility backend registered its initial, unpublished entry. */
		state->entry = TempResultLookup(strVal(linitial(data)));
		if (!state->entry || state->entry->vid != intVal(lsecond(data)))
			elog(ERROR, "catalogless writer target identity changed");
		TempResultCheckOwner(state->entry);
	}
	else
		state->entry = TempResultRegister(strVal(linitial(data)), intVal(lsecond(data)),
										  CataloglessUnpackDesc(lthird(data)),
										  CataloglessUnpackPolicy(lfourth(data)),
										  (OnCommitAction) intVal(list_nth(data, 4)));
	state->store = TempResultCreateWriter(state->entry);
	if (child == NULL || child->ExecProcNode == NULL)
		elog(ERROR, "catalogless writer has no initialized input plan");
	for (;;)
	{
		slot = ExecProcNode(child);
		if (TupIsNull(slot))
			break;
		CHECK_FOR_INTERRUPTS();
		write_row(state, slot);
		count++;
	}
	TempResultFinishWriter(state->store);
	state->store = NULL;
	TempResultPublish(state->entry, count);
	css->ss.ps.state->es_processed += count;
	state->finished = true;
	return NULL;
}

static void
write_end(CustomScanState *css)
{
	ExecEndNode(linitial(css->custom_ps));
}

static void
write_rescan(CustomScanState *css)
{
	elog(ERROR, "catalogless writer cannot be rescanned");
}
