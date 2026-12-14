#include "postgres.h"

#include "cdb/cdbplan.h"
#include "nodes/makefuncs.h"
#include "optimizer/optimizer.h"
#include "tcop/tcopprot.h"

#include "planner_integration_tests.h"

#include "src/assertions.h"
#include "src/planner_test_helpers.h"


static void
test_stable_function_in_subquery_is_evaluated_to_const()
{
	const char *query_string = "select * from (select now()) a;";

	Query *query = make_query(query_string);
	PlannedStmt *plannedstmt = planner(query, query_string, 0, NULL);

	TargetEntry *tle = get_target_entry_from_root_plan_node(plannedstmt);

	assert_that_bool(IsA(tle->expr, Const), is_equal_to(true));
}

static void
test_stable_function_in_simple_query_is_not_evaluated_in_planner()
{
	const char *query_string = "select now();";

	Query *query = make_query(query_string);
	PlannedStmt *plannedstmt = planner(query, query_string, 0, NULL);

	TargetEntry *tle = get_target_entry_from_root_plan_node(plannedstmt);

	assert_that_bool(IsA(tle->expr, FuncExpr), is_equal_to(true));
}

/* Rewrite Vars only in executable fields of the plan. */
static Node *
change_varno(Node *node, void *context)
{
	if (node && IsA(node, Var))
	{
		Var		   *var = copyObject((Var *) node);

		var->varno++;
		return (Node *) var;
	}
	return plan_tree_mutator(node, change_varno, context, false);
}

static void
test_custom_scan_mutator(void)
{
	CustomScan *scan = makeNode(CustomScan);
	Result	   *child = makeNode(Result);
	Var		   *var = makeVar(1, 1, BOOLOID, -1, InvalidOid, 0);
	CustomScan *copy;
	Result	   *newchild;
	TargetEntry *tle;

	child->resconstantqual = (Node *) var;
	scan->custom_plans = list_make1(child);
	scan->custom_exprs = list_make1(var);
	scan->custom_scan_tlist = list_make1(makeTargetEntry((Expr *) var, 1, NULL, false));
	/* Use a Var here too, to detect unwanted recursion into provider data. */
	scan->custom_private = list_make1(var);
	scan->custom_relids = bms_make_singleton(1);

	copy = (CustomScan *) change_varno((Node *) scan, NULL);
	newchild = linitial_node(Result, copy->custom_plans);
	tle = linitial_node(TargetEntry, copy->custom_scan_tlist);
	if (newchild == child || castNode(Var, newchild->resconstantqual)->varno != 2)
		elog(ERROR, "CustomScan child plan was not rewritten");
	if (linitial_node(Var, copy->custom_exprs)->varno != 2 ||
		castNode(Var, tle->expr)->varno != 2 || var->varno != 1)
		elog(ERROR, "incorrect CustomScan expression rewrite");
	if (linitial(copy->custom_private) == var ||
		!equal(copy->custom_private, scan->custom_private))
		elog(ERROR, "CustomScan private data must be copied verbatim");
	if (copy->custom_relids == scan->custom_relids ||
		!bms_equal(copy->custom_relids, scan->custom_relids))
		elog(ERROR, "CustomScan relation IDs were not copied");
}

void
run_planner_integration_test_suite(void)
{
	/*
	 * Tests that are generic between planner and optimizer
	 */
	test_stable_function_in_subquery_is_evaluated_to_const();
	test_stable_function_in_simple_query_is_not_evaluated_in_planner();
	test_custom_scan_mutator();
}
