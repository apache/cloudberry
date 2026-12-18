#include <stdarg.h>
#include <stddef.h>
#include <setjmp.h>
#include "cmockery.h"

#include "postgres.h"
#include "nodes/makefuncs.h"
#include "utils/memutils.h"

#include "../memquota.c"

/* ==================== ComputeMemLimitForChildGroups ==================== */

/*
 * Tests that EagerFree computes the memory limits for child groups accurately
 * No rounding error is allowed due to scaleFactor. The sum of the child group
 * memory amounts must equal the sum of the parent group (MPP-23130)
 */
static void
test__ComputeMemLimitForChildGroups_rounding(void **state)
{
	OperatorGroupNode *parentGroup = (OperatorGroupNode *) palloc0(sizeof(OperatorGroupNode));
	OperatorGroupNode *childGroup1 = (OperatorGroupNode *) palloc0(sizeof(OperatorGroupNode));
	OperatorGroupNode *childGroup2 = (OperatorGroupNode *) palloc0(sizeof(OperatorGroupNode));

	parentGroup->childGroups = NIL;
	parentGroup->childGroups = lappend(parentGroup->childGroups, childGroup1);
	parentGroup->childGroups = lappend(parentGroup->childGroups, childGroup2);

	*gp_resmanager_memory_policy_auto_fixed_mem = 100;

	/* Case where rounding does not cause error */
	parentGroup->groupMemKB = 3000;
	childGroup1->numMemIntenseOps = 2;
	childGroup2->numMemIntenseOps = 3;

	childGroup1->numNonMemIntenseOps = 2;
	childGroup2->numNonMemIntenseOps = 3;

	/*
	 * For these values, we have the following:
	 *   parentGroupMemKB = 3000
	 *
	 *   childGroupMemKB_1 = 1200 ; SF_1 = 0.4
	 *   ===> Calculation with rounding: (1200 / 0.4) * 0.4 = 1200
	 *
	 *   childGroupMemKB_2 = 1800 ; SF_2 = 0.6
	 *   ===> Calculation with rounding: (1800 / 0.6) * 0.6 = 1800
	 *
	 *   Assert: 1200 + 1800 = 3000, PASS
	 */

	ComputeMemLimitForChildGroups(parentGroup);

	assert_int_equal(childGroup1->groupMemKB + childGroup2->groupMemKB, parentGroup->groupMemKB);


	/* Case where rounding would cause error */
	MemSet(childGroup1, 0, sizeof(OperatorGroupNode));
	MemSet(childGroup2, 0, sizeof(OperatorGroupNode));

	parentGroup->groupMemKB = 3000;
	childGroup1->numMemIntenseOps = 2;
	childGroup2->numMemIntenseOps = 3;

	childGroup1->numNonMemIntenseOps = 2;
	childGroup2->numNonMemIntenseOps = 4;

	/*
	 * For these values, we have the following:
	 *   parentGroupMemKB = 3000
	 *
	 *   childGroupMemKB_1 = 1160 ; SF_1 = 0.386667
	 *   ===> Calculation with rounding: (1160 /  0.386667) *  0.386667 = 1160
	 *
	 *   childGroupMemKB_2 = 1840 ; SF_2 = 0.613333
	 *   ===> Calculation with rounding: (1840 / 0.613333) * 0.613333 = 1839 (!)
	 *
	 *   Assert: 1160 + 1839 = 2999, FAIL!!
	 */

	ComputeMemLimitForChildGroups(parentGroup);

	assert_int_equal(childGroup1->groupMemKB + childGroup2->groupMemKB, parentGroup->groupMemKB);

}

/* ==================== Append memory accounting ==================== */

/*
 * A Sort consumes an Append of three HashAggregates.  Each aggregate starts
 * its own eager-free group, but its hash table can outlive its branch and must
 * also be counted in the Sort's group.  With nesting, put two of the aggregates
 * below another Append to check that their contributions survive both levels.
 */
static void
check_append_agg_memory(bool nested, ResManagerMemoryPolicy policy)
{
	PlannedStmt *stmt = makeNode(PlannedStmt);
	Sort	   *sort = makeNode(Sort);
	Append	   *append = makeNode(Append);
	Agg		   *aggs[3];
	int			i;
	uint64		expectedMemKB;

	stmt->planTree = (Plan *) sort;
	outerPlan(sort) = (Plan *) append;
	for (i = 0; i < lengthof(aggs); i++)
	{
		aggs[i] = makeNode(Agg);
		aggs[i]->aggstrategy = AGG_HASHED;
		outerPlan(aggs[i]) = (Plan *) makeNode(SeqScan);
		append->appendplans = lappend(append->appendplans, aggs[i]);
	}
	if (nested)
	{
		Append	   *inner = makeNode(Append);

		inner->appendplans = list_make2(aggs[0], aggs[1]);
		list_free(append->appendplans);
		append->appendplans = list_make2(inner, aggs[2]);
	}

	*gp_resmanager_memory_policy_auto_fixed_mem = 100;

	if (policy == RESMANAGER_MEMORY_POLICY_AUTO)
	{
		/*
		 * Reserve 100 kB each for the outer Append and one scan, plus
		 * another 100 kB for the inner Append when present.  All four
		 * memory-intensive operators share the remainder of the 6000 kB budget.
		 */
		PolicyAutoAssignOperatorMemoryKB(stmt, 6000 * 1024);
		expectedMemKB = nested ? 1425 : 1450;
	}
	else
	{
		/*
		 * EAGER_FREE places the scans in the child groups.  The Sort's group
		 * contains the Append(s), Sort and all three aggregate roots.  The root
		 * quotas are limited by this group, not their larger child-group quotas.
		 */
		PolicyEagerFreeAssignOperatorMemoryKB(stmt, 6000 * 1024);
		expectedMemKB = nested ? 1450 : 1475;
	}
	assert_int_equal(sort->plan.operatorMemKB, expectedMemKB);
	for (i = 0; i < lengthof(aggs); i++)
		assert_int_equal(aggs[i]->plan.operatorMemKB, expectedMemKB);
}

static void
test__append_aggregates_auto(void **state)
{
	check_append_agg_memory(false, RESMANAGER_MEMORY_POLICY_AUTO);
}

static void
test__append_aggregates_eager_free(void **state)
{
	check_append_agg_memory(false, RESMANAGER_MEMORY_POLICY_EAGER_FREE);
}

static void
test__nested_append_aggregates_auto(void **state)
{
	check_append_agg_memory(true, RESMANAGER_MEMORY_POLICY_AUTO);
}

static void
test__nested_append_aggregates_eager_free(void **state)
{
	check_append_agg_memory(true, RESMANAGER_MEMORY_POLICY_EAGER_FREE);
}

/* Both policies must leave the same budget for a Sort over plain scans. */
static void
check_scan_memory(Plan *input, uint64 expectedSortMemKB)
{
	PlannedStmt *stmt = makeNode(PlannedStmt);
	Sort	   *sort = makeNode(Sort);

	stmt->planTree = (Plan *) sort;
	outerPlan(sort) = input;
	*gp_resmanager_memory_policy_auto_fixed_mem = 100;

	PolicyAutoAssignOperatorMemoryKB(stmt, 2048 * 1024);
	assert_int_equal(sort->plan.operatorMemKB, expectedSortMemKB);
	PolicyEagerFreeAssignOperatorMemoryKB(stmt, 2048 * 1024);
	assert_int_equal(sort->plan.operatorMemKB, expectedSortMemKB);
}

static void
test__partition_scans(void **state)
{
	Append	   *append = makeNode(Append);
	int			i;

	for (i = 0; i < 200; i++)
		append->appendplans = lappend(append->appendplans, makeNode(SeqScan));

	/* Reserve only 100 kB for the Append and 100 kB for one partition scan. */
	check_scan_memory((Plan *) append, 1848);
}

static void
test__concurrent_branches(void **state)
{
	Append	   *append = makeNode(Append);
	MergeAppend *merge = makeNode(MergeAppend);

	append->nasyncplans = 1;
	append->appendplans = list_make3(makeNode(SeqScan), makeNode(SeqScan),
									  makeNode(SeqScan));
	merge->mergeplans = list_make3(makeNode(SeqScan), makeNode(SeqScan),
									 makeNode(SeqScan));

	/* Neither node can reuse the fixed allowance across its three scans. */
	check_scan_memory((Plan *) append, 1648);
	check_scan_memory((Plan *) merge, 1648);
}

/*
 * Check the final quotas, including the branch operators' parent-group limits.
 * These fixtures have one outer Sort and three memory-intensive branch nodes.
 * The expected values below are derived from a 6000 kB budget and 100 kB fixed
 * allowances; they do not depend on the counters computed by the walkers.
 */
static PlannedStmt *
make_append_stmt(List *branches)
{
	PlannedStmt *stmt = makeNode(PlannedStmt);
	Sort	   *sort = makeNode(Sort);
	Append	   *append = makeNode(Append);

	append->appendplans = branches;
	outerPlan(sort) = (Plan *) append;
	stmt->planTree = (Plan *) sort;
	return stmt;
}

static void
check_operator_quotas(PlannedStmt *stmt, List *operators,
					  uint64 autoMemKB, uint64 eagerMemKB)
{
	ListCell   *lc;

	*gp_resmanager_memory_policy_auto_fixed_mem = 100;
	PolicyAutoAssignOperatorMemoryKB(stmt, 6000 * 1024);
	assert_int_equal(stmt->planTree->operatorMemKB, autoMemKB);
	foreach(lc, operators)
		assert_int_equal(((Plan *) lfirst(lc))->operatorMemKB, autoMemKB);

	PolicyEagerFreeAssignOperatorMemoryKB(stmt, 6000 * 1024);
	assert_int_equal(stmt->planTree->operatorMemKB, eagerMemKB);
	foreach(lc, operators)
		assert_int_equal(((Plan *) lfirst(lc))->operatorMemKB, eagerMemKB);
}

/* Make unary branch nodes with one fixed-memory scan below each of them. */
static Plan *
make_unary_branch(NodeTag tag)
{
	Plan	   *plan;

	switch (tag)
	{
		case T_Sort:
			plan = (Plan *) makeNode(Sort);
			break;
		case T_IncrementalSort:
			plan = (Plan *) makeNode(IncrementalSort);
			break;
		case T_Material:
			plan = (Plan *) makeNode(Material);
			break;
		case T_ShareInputScan:
			plan = (Plan *) makeNode(ShareInputScan);
			break;
		case T_WindowAgg:
			plan = (Plan *) makeNode(WindowAgg);
			break;
		case T_WindowHashAgg:
			plan = (Plan *) makeNode(WindowHashAgg);
			break;
		case T_TableFunctionScan:
			plan = (Plan *) makeNode(TableFunctionScan);
			break;
		case T_Result:
			plan = (Plan *) makeNode(Result);
			plan->targetlist =
				list_make1(makeTargetEntry((Expr *) makeNode(FuncExpr),
										 1, NULL, false));
			break;
		case T_Agg:
			plan = (Plan *) makeNode(Agg);
			((Agg *) plan)->aggstrategy = AGG_HASHED;
			break;
		default:
			elog(ERROR, "unexpected node type in memory quota test: %d", tag);
			return NULL;
	}

	outerPlan(plan) = (Plan *) makeNode(SeqScan);
	return plan;
}

static void
test__append_blocking_nodes(void **state)
{
	const NodeTag tags[] = {T_Sort, T_Material};
	int			i;
	int			j;

	for (i = 0; i < lengthof(tags); i++)
	{
		List	   *branches = NIL;

		for (j = 0; j < 3; j++)
		{
			Plan	   *plan = make_unary_branch(tags[i]);

			if (IsA(plan, Material))
				((Material *) plan)->cdb_strict = true;
			branches = lappend(branches, plan);
		}
		/* AUTO: 2 fixed nodes; EAGER_FREE: only Append in the parent group. */
		check_operator_quotas(make_append_stmt(branches), branches, 1450, 1475);
	}
}

static void
test__append_nonblocking_nodes(void **state)
{
	const NodeTag tags[] = {T_IncrementalSort, T_Material, T_ShareInputScan,
		T_WindowAgg, T_WindowHashAgg, T_TableFunctionScan, T_Result};
	int			i;
	int			j;

	for (i = 0; i < lengthof(tags); i++)
	{
		List	   *branches = NIL;

		for (j = 0; j < 3; j++)
			branches = lappend(branches, make_unary_branch(tags[i]));
		/* Both policies: Append + one scan, and all four heavy operators. */
		check_operator_quotas(make_append_stmt(branches), branches, 1450, 1450);
	}
}

static void
test__append_function_scans(void **state)
{
	List	   *branches = list_make3(makeNode(FunctionScan),
									  makeNode(FunctionScan),
									  makeNode(FunctionScan));

	/* FunctionScan is a leaf: Append is the only fixed-memory operator. */
	check_operator_quotas(make_append_stmt(branches), branches, 1475, 1475);
}

static void
test__append_aggregate_variants(void **state)
{
	int			variant;
	int			i;

	for (variant = 0; variant < 5; variant++)
	{
		List	   *branches = NIL;

		for (i = 0; i < 3; i++)
		{
			Agg		   *agg = (Agg *) make_unary_branch(T_Agg);

			if (variant == 0)
				agg->streaming = true;
			else if (variant == 1)
				agg->aggstrategy = AGG_MIXED;
			else
			{
				Aggref	   *ref = makeNode(Aggref);

				agg->aggstrategy = variant == 4 ? AGG_PLAIN : AGG_SORTED;
				if (variant == 3)
				{
					ref->aggdistinct = list_make1(makeNode(SortGroupClause));
					agg->plan.qual = list_make1(ref);
				}
				else
				{
					ref->aggorder = list_make1(makeNode(SortGroupClause));
					agg->plan.targetlist =
						list_make1(makeTargetEntry((Expr *) ref, 1, NULL, false));
				}
			}
			branches = lappend(branches, agg);
		}
		/* Only the plain aggregate starts an eager-free child group here. */
		check_operator_quotas(make_append_stmt(branches), branches,
							 1450, variant == 4 ? 1475 : 1450);
	}
}

static void
test__append_parameterized_nodes(void **state)
{
	const NodeTag tags[] = {T_Agg, T_Sort, T_Material};
	int			i;
	int			j;

	for (i = 0; i < lengthof(tags); i++)
	{
		List	   *branches = NIL;

		for (j = 0; j < 3; j++)
		{
			Plan	   *plan = make_unary_branch(tags[i]);

			if (IsA(plan, Material))
				((Material *) plan)->cdb_strict = true;
			plan->extParam = bms_make_singleton(0);
			branches = lappend(branches, plan);
		}
		/* External parameters prevent child groups, not heavy-node counting. */
		check_operator_quotas(make_append_stmt(branches), branches, 1450, 1450);
	}
}

static void
test__append_hash_joins(void **state)
{
	List	   *branches = NIL;
	List	   *hashes = NIL;
	int			i;

	for (i = 0; i < 3; i++)
	{
		HashJoin   *join = makeNode(HashJoin);
		Hash	   *hash = makeNode(Hash);

		outerPlan(hash) = (Plan *) makeNode(SeqScan);
		outerPlan(join) = (Plan *) makeNode(SeqScan);
		innerPlan(join) = (Plan *) hash;
		branches = lappend(branches, join);
		hashes = lappend(hashes, hash);
	}
	/* Count Hash, not HashJoin. The build-side scan is in a child group. */
	check_operator_quotas(make_append_stmt(branches), hashes, 1400, 1425);
}

static void
test__append_bitmap_scans(void **state)
{
	List	   *branches = NIL;
	List	   *bitmaps = NIL;
	int			i;

	for (i = 0; i < 3; i++)
	{
		BitmapHeapScan *heap = makeNode(BitmapHeapScan);
		BitmapIndexScan *bitmap = makeNode(BitmapIndexScan);

		outerPlan(heap) = (Plan *) bitmap;
		branches = lappend(branches, heap);
		bitmaps = lappend(bitmaps, bitmap);
	}
	/* Append + one heap scan are fixed; all three bitmap nodes are heavy. */
	check_operator_quotas(make_append_stmt(branches), bitmaps, 1450, 1450);
}

static void
test__mixed_append_branches(void **state)
{
	Result	   *result = makeNode(Result);
	WindowAgg  *window1 = makeNode(WindowAgg);
	WindowAgg  *window2 = makeNode(WindowAgg);
	Result	   *projection = makeNode(Result);
	Material   *material = makeNode(Material);
	List	   *branches;
	List	   *operators;

	outerPlan(result) = (Plan *) makeNode(SeqScan);
	outerPlan(window1) = (Plan *) projection;
	outerPlan(projection) = (Plan *) makeNode(SeqScan);
	outerPlan(window2) = (Plan *) material;
	outerPlan(material) = (Plan *) makeNode(SeqScan);
	branches = list_make3(result, window1, window2);
	operators = list_make3(window1, window2, material);

	/* Branch heavy counts are 0, 1, 2; fixed counts are 2, 2, 1. */
	check_operator_quotas(make_append_stmt(branches), operators, 1425, 1425);
}

static void
test__append_common_subplans(void **state)
{
	int			location;
	int			i;

	/* Common fields must be walked once, before the branch-local counters. */
	for (location = 0; location < 3; location++)
	{
		List	   *branches = NIL;
		PlannedStmt *stmt;
		Append	   *append;
		SubPlan    *subplan = makeNode(SubPlan);
		Plan	   *subsort = make_unary_branch(T_Sort);

		for (i = 0; i < 3; i++)
			branches = lappend(branches, make_unary_branch(T_Agg));
		stmt = make_append_stmt(branches);
		append = (Append *) outerPlan(stmt->planTree);
		stmt->subplans = list_make1(subsort);
		subplan->plan_id = 1;
		if (location == 0)
			append->plan.initPlan = list_make1(subplan);
		else if (location == 1)
			append->plan.qual = list_make1(subplan);
		else
			append->plan.targetlist =
				list_make1(makeTargetEntry((Expr *) subplan, 1, NULL, false));

		/* Five heavy nodes; 3 fixed nodes in AUTO, 1 in the parent group. */
		check_operator_quotas(stmt, lappend(list_copy(branches), subsort),
							 1140, 1180);
	}
}

static void
test__append_branch_subplans(void **state)
{
	List	   *branches = NIL;
	List	   *aggregates = NIL;
	PlannedStmt *stmt;
	int			i;

	for (i = 0; i < 3; i++)
	{
		SeqScan    *scan = makeNode(SeqScan);
		SubPlan    *subplan = makeNode(SubPlan);

		subplan->plan_id = i + 1;
		scan->scan.plan.qual = list_make1(subplan);
		branches = lappend(branches, scan);
		aggregates = lappend(aggregates, make_unary_branch(T_Agg));
	}
	stmt = make_append_stmt(branches);
	stmt->subplans = aggregates;

	/* Include every heavy SubPlan, even though its containing scan is light. */
	check_operator_quotas(stmt, aggregates, 1425, 1450);
}

static void
test__concurrent_heavy_branches(void **state)
{
	int			merge;
	int			i;

	for (merge = 0; merge < 2; merge++)
	{
		List	   *branches = NIL;
		PlannedStmt *stmt;

		for (i = 0; i < 3; i++)
			branches = lappend(branches, make_unary_branch(T_Sort));
		stmt = make_append_stmt(branches);
		if (merge)
		{
			MergeAppend *append = makeNode(MergeAppend);

			append->mergeplans = branches;
			outerPlan(stmt->planTree) = (Plan *) append;
		}
		else
			((Append *) outerPlan(stmt->planTree))->nasyncplans = 1;

		/* Concurrent branches still reserve all three scans in AUTO. */
		check_operator_quotas(stmt, branches, 1400, 1475);
	}
}

static void
test__auto_statement_memory_no_spill(void **state)
{
	List	   *branches = NIL;
	PlannedStmt *stmt;
	uint64		budget;
	int			i;

	for (i = 0; i < 3; i++)
		branches = lappend(branches, make_unary_branch(T_Agg));
	stmt = make_append_stmt(branches);
	*gp_resmanager_memory_policy_auto_fixed_mem = 100;

	/* The inverse calculation must also count all four heavy operators. */
	budget = PolicyAutoStatementMemForNoSpill(stmt, 1500 * 1024);
	assert_int_equal(budget, 6200 * 1024);
	PolicyAutoAssignOperatorMemoryKB(stmt, budget);
	assert_int_equal(stmt->planTree->operatorMemKB, 1500);
}

/* ==================== main ==================== */
int
main(int argc, char* argv[])
{
	cmockery_parse_arguments(argc, argv);

	const UnitTest tests[] = {
		unit_test(test__ComputeMemLimitForChildGroups_rounding),
		unit_test(test__append_aggregates_auto),
		unit_test(test__append_aggregates_eager_free),
		unit_test(test__nested_append_aggregates_auto),
		unit_test(test__nested_append_aggregates_eager_free),
		unit_test(test__partition_scans),
		unit_test(test__concurrent_branches),
		unit_test(test__append_blocking_nodes),
		unit_test(test__append_nonblocking_nodes),
		unit_test(test__append_function_scans),
		unit_test(test__append_aggregate_variants),
		unit_test(test__append_parameterized_nodes),
		unit_test(test__append_hash_joins),
		unit_test(test__append_bitmap_scans),
		unit_test(test__mixed_append_branches),
		unit_test(test__append_common_subplans),
		unit_test(test__append_branch_subplans),
		unit_test(test__concurrent_heavy_branches),
		unit_test(test__auto_statement_memory_no_spill)
	};

	MemoryContextInit();

	return run_tests(tests);
}
