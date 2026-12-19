/*--------------------------------------------------------------------------
 *
 * test_custom_scan.c
 *		A pass-through custom scan that keeps its child in custom_plans.
 *
 * When test_custom_scan.enable is on, a planner hook wraps every Motion,
 * Agg and SeqScan node of a SELECT in a "TestPassThrough" CustomScan whose
 * only child is the original node, kept in custom_plans/custom_ps.  The
 * custom scan returns its child's tuples unchanged.  This exercises the
 * executor's handling of plan nodes below a custom scan: slices rooted at a
 * Motion in custom_ps, squelching, rescans with changed parameters,
 * EXPLAIN ANALYZE statistics, and the evaluation of stable functions before
 * dispatch.
 *
 * The module must be loaded in every QE too, before the plan is
 * deserialized, e.g. with session_preload_libraries.
 *
 * IDENTIFICATION
 *		src/test/modules/test_custom_scan/test_custom_scan.c
 *
 * -------------------------------------------------------------------------
 */

#include "postgres.h"

#include "cdb/cdbllize.h"
#include "executor/executor.h"
#include "executor/tuptable.h"
#include "fmgr.h"
#include "nodes/extensible.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "nodes/plannodes.h"
#include "optimizer/planner.h"
#include "optimizer/walkers.h"
#include "utils/guc.h"

PG_MODULE_MAGIC;

void		_PG_init(void);

static bool test_custom_scan_enable = false;
static planner_hook_type prev_planner_hook = NULL;

static Node *create_pass_through_state(CustomScan *cscan);
static void begin_pass_through(CustomScanState *node, EState *estate,
							   int eflags);
static TupleTableSlot *exec_pass_through(CustomScanState *node);
static void end_pass_through(CustomScanState *node);
static void rescan_pass_through(CustomScanState *node);

static CustomScanMethods pass_through_plan_methods = {
	"TestPassThrough",
	create_pass_through_state
};

static CustomExecMethods pass_through_exec_methods = {
	"TestPassThrough",
	begin_pass_through,
	exec_pass_through,
	end_pass_through,
	rescan_pass_through,
	NULL,						/* MarkPosCustomScan */
	NULL,						/* RestrPosCustomScan */
	NULL,						/* EstimateDSMCustomScan */
	NULL,						/* InitializeDSMCustomScan */
	NULL,						/* ReInitializeDSMCustomScan */
	NULL,						/* InitializeWorkerCustomScan */
	NULL,						/* ShutdownCustomScan */
	NULL						/* ExplainCustomScan */
};

/*
 * Wrap 'child' in a TestPassThrough CustomScan that emits the child's
 * output columns as they are.
 */
static Plan *
make_pass_through(Plan *child, int *next_plan_node_id)
{
	CustomScan *cscan = makeNode(CustomScan);
	Plan	   *plan = &cscan->scan.plan;
	List	   *tlist = NIL;
	List	   *scan_tlist = NIL;
	ListCell   *lc;

	/*
	 * The scan tuple is the child's output row, described by OUTER_VAR Vars
	 * (EXPLAIN takes the first of custom_plans as the OUTER referent); the
	 * targetlist returns it as is.
	 */
	foreach(lc, child->targetlist)
	{
		TargetEntry *tle = (TargetEntry *) lfirst(lc);
		Var		   *var;

		var = makeVarFromTargetEntry(OUTER_VAR, tle);
		scan_tlist = lappend(scan_tlist,
							 makeTargetEntry((Expr *) var, tle->resno,
											 tle->resname, tle->resjunk));
		var = makeVarFromTargetEntry(INDEX_VAR, tle);
		tlist = lappend(tlist, makeTargetEntry((Expr *) var, tle->resno,
											   tle->resname, tle->resjunk));
	}

	plan->startup_cost = child->startup_cost;
	plan->total_cost = child->total_cost;
	plan->plan_rows = child->plan_rows;
	plan->plan_width = child->plan_width;
	plan->parallel_aware = false;
	plan->parallel_safe = child->parallel_safe;
	plan->plan_node_id = (*next_plan_node_id)++;
	plan->targetlist = tlist;
	plan->extParam = bms_copy(child->extParam);
	plan->allParam = bms_copy(child->allParam);
	plan->flow = child->flow;
	plan->locustype = child->locustype;
	plan->parallel = child->parallel;

	cscan->scan.scanrelid = 0;
	cscan->custom_plans = list_make1(child);
	cscan->custom_scan_tlist = scan_tlist;
	cscan->methods = &pass_through_plan_methods;

	return (Plan *) cscan;
}

static Plan *
wrap_plan_tree(Plan *plan, int *next_plan_node_id)
{
	if (plan == NULL)
		return NULL;

	plan->lefttree = wrap_plan_tree(plan->lefttree, next_plan_node_id);
	plan->righttree = wrap_plan_tree(plan->righttree, next_plan_node_id);

	if (IsA(plan, Append))
	{
		ListCell   *lc;

		foreach(lc, ((Append *) plan)->appendplans)
			lfirst(lc) = wrap_plan_tree(lfirst(lc), next_plan_node_id);
	}
	else if (IsA(plan, SubqueryScan))
	{
		SubqueryScan *sscan = (SubqueryScan *) plan;

		sscan->subplan = wrap_plan_tree(sscan->subplan, next_plan_node_id);
	}

	if (IsA(plan, Motion) || IsA(plan, Agg) || IsA(plan, SeqScan))
		return make_pass_through(plan, next_plan_node_id);

	return plan;
}

typedef struct MaxPlanNodeIdContext
{
	plan_tree_base_prefix base;
	int			max_id;
} MaxPlanNodeIdContext;

static bool
max_plan_node_id_walker(Node *node, MaxPlanNodeIdContext *context)
{
	if (node == NULL)
		return false;
	if (is_plan_node(node))
		context->max_id = Max(context->max_id, ((Plan *) node)->plan_node_id);
	return plan_tree_walker(node, max_plan_node_id_walker, context, false);
}

static PlannedStmt *
test_custom_scan_planner(Query *parse, const char *query_string,
						 int cursorOptions, ParamListInfo boundParams,
						 OptimizerOptions *optimizer_options)
{
	PlannedStmt *result;
	MaxPlanNodeIdContext context;
	int			next_plan_node_id;
	ListCell   *lc;

	if (prev_planner_hook)
		result = prev_planner_hook(parse, query_string, cursorOptions,
								   boundParams, optimizer_options);
	else
		result = standard_planner(parse, query_string, cursorOptions,
								  boundParams, optimizer_options);

	if (!test_custom_scan_enable || result->commandType != CMD_SELECT)
		return result;

	/* New plan nodes get ids above all the existing ones. */
	exec_init_plan_tree_base(&context.base, result);
	context.max_id = 0;
	(void) max_plan_node_id_walker((Node *) result->planTree, &context);
	foreach(lc, result->subplans)
		(void) max_plan_node_id_walker(lfirst(lc), &context);
	next_plan_node_id = context.max_id + 1;

	result->planTree = wrap_plan_tree(result->planTree, &next_plan_node_id);
	foreach(lc, result->subplans)
		lfirst(lc) = wrap_plan_tree(lfirst(lc), &next_plan_node_id);

	return result;
}

static Node *
create_pass_through_state(CustomScan *cscan)
{
	CustomScanState *css = makeNode(CustomScanState);

	css->methods = &pass_through_exec_methods;
	return (Node *) css;
}

static void
begin_pass_through(CustomScanState *node, EState *estate, int eflags)
{
	CustomScan *cscan = (CustomScan *) node->ss.ps.plan;
	PlanState  *child;

	child = ExecInitNode(linitial(cscan->custom_plans), estate, eflags);
	node->custom_ps = list_make1(child);
}

static TupleTableSlot *
exec_pass_through(CustomScanState *node)
{
	PlanState  *child = linitial(node->custom_ps);
	TupleTableSlot *slot;

	slot = ExecProcNode(child);
	if (TupIsNull(slot))
		return ExecClearTuple(node->ss.ps.ps_ResultTupleSlot);

	return ExecCopySlot(node->ss.ps.ps_ResultTupleSlot, slot);
}

static void
end_pass_through(CustomScanState *node)
{
	PlanState  *child = linitial(node->custom_ps);

	/*
	 * Squelching a custom scan must reach a Motion in its custom_ps, so that
	 * the Motion tells its senders to stop.
	 */
	if (node->ss.ps.squelched && IsA(child, MotionState) && !child->squelched)
		elog(WARNING, "Motion below a squelched custom scan was not squelched");

	ExecEndNode(child);
}

static void
rescan_pass_through(CustomScanState *node)
{
	PlanState  *child = linitial(node->custom_ps);

	/*
	 * If chgParam of the child is not null, the child will be re-scanned by
	 * the first ExecProcNode.
	 */
	if (child->chgParam == NULL)
		ExecReScan(child);
}

void
_PG_init(void)
{
	DefineCustomBoolVariable("test_custom_scan.enable",
							 "Wrap Motion, Agg and SeqScan nodes in a pass-through custom scan.",
							 NULL,
							 &test_custom_scan_enable,
							 false,
							 PGC_USERSET,
							 0,
							 NULL,
							 NULL,
							 NULL);

	RegisterCustomScanMethods(&pass_through_plan_methods);

	prev_planner_hook = planner_hook;
	planner_hook = test_custom_scan_planner;
}
