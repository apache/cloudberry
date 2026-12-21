#include <stdarg.h>
#include <stddef.h>
#include <setjmp.h>
#include "cmockery.h"

#include "postgres.h"
#include "nodes/makefuncs.h"
#include "utils/memutils.h"

#ifdef USE_ASSERT_CHECKING
/* Capture assertions deliberately exercised by the PlanState fixtures. */
static jmp_buf quota_assert_env;
static bool quota_assert_expected;

static void
quota_assert_failed(const char *conditionName, const char *fileName, int lineNumber)
{
	if (quota_assert_expected)
		longjmp(quota_assert_env, 1);
	mock_assert(false, conditionName, fileName, lineNumber);
}

#define ExceptionalCondition(conditionName, fileName, lineNumber) \
	quota_assert_failed(conditionName, fileName, lineNumber)
#endif
#include "../memquota.c"
#ifdef USE_ASSERT_CHECKING
#undef ExceptionalCondition
#endif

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
	parentGroup->maxNumConcMemIntenseOps = 5;
	parentGroup->maxNumConcNonMemIntenseOps = 5;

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
	parentGroup->maxNumConcNonMemIntenseOps = 6;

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
		PolicyAutoAssignOperatorMemoryKB(stmt, 6000 * 1024, 0);
		expectedMemKB = nested ? 1425 : 1450;
	}
	else
	{
		/*
		 * EAGER_FREE places the scans in the child groups.  The Sort's group
		 * contains the Append(s), Sort and all three aggregate roots.  The root
		 * quotas are limited by this group, not their larger child-group quotas.
		 */
		PolicyEagerFreeAssignOperatorMemoryKB(stmt, 6000 * 1024, 0);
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

	PolicyAutoAssignOperatorMemoryKB(stmt, 2048 * 1024, 0);
	assert_int_equal(sort->plan.operatorMemKB, expectedSortMemKB);
	PolicyEagerFreeAssignOperatorMemoryKB(stmt, 2048 * 1024, 0);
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
check_operator_quotas_flags(PlannedStmt *stmt, List *operators,
							uint64 autoMemKB, uint64 eagerMemKB, int eflags)
{
	ListCell   *lc;

	*gp_resmanager_memory_policy_auto_fixed_mem = 100;
	PolicyAutoAssignOperatorMemoryKB(stmt, 6000 * 1024, eflags);
	assert_int_equal(stmt->planTree->operatorMemKB, autoMemKB);
	foreach(lc, operators)
		assert_int_equal(((Plan *) lfirst(lc))->operatorMemKB, autoMemKB);

	PolicyEagerFreeAssignOperatorMemoryKB(stmt, 6000 * 1024, eflags);
	assert_int_equal(stmt->planTree->operatorMemKB, eagerMemKB);
	foreach(lc, operators)
		assert_int_equal(((Plan *) lfirst(lc))->operatorMemKB, eagerMemKB);
}

static void
check_operator_quotas(PlannedStmt *stmt, List *operators,
					  uint64 autoMemKB, uint64 eagerMemKB)
{
	check_operator_quotas_flags(stmt, operators, autoMemKB, eagerMemKB, 0);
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
		/* Sort releases its storage; strict Material keeps a rewind buffer. */
		check_operator_quotas(make_append_stmt(branches), branches,
							 tags[i] == T_Sort ? 2900 : 1450,
							 tags[i] == T_Sort ? 2950 : 1475);
	}
}

static void
test__append_nonblocking_nodes(void **state)
{
	const NodeTag tags[] = {T_IncrementalSort, T_ShareInputScan,
		T_WindowAgg, T_WindowHashAgg, T_TableFunctionScan, T_Result};
	int			i;
	int			j;

	for (i = 0; i < lengthof(tags); i++)
	{
		List	   *branches = NIL;

		for (j = 0; j < 3; j++)
			branches = lappend(branches, make_unary_branch(tags[i]));
		/* WindowAgg releases its partition buffer after fully consuming input. */
		check_operator_quotas(make_append_stmt(branches), branches,
							 tags[i] == T_WindowAgg ? 2900 : 1450,
							 tags[i] == T_WindowAgg ? 2900 : 1450);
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
		/* extParam prevents a child group, but alone does not delay Sort EOF cleanup. */
		check_operator_quotas(make_append_stmt(branches), branches,
							 tags[i] == T_Sort ? 2900 : 1450,
							 tags[i] == T_Sort ? 2900 : 1450);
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
	check_operator_quotas(make_append_stmt(branches), hashes, 2800, 2850);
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
	/* The heap scan frees its bitmap before Append advances. */
	check_operator_quotas(make_append_stmt(branches), bitmaps, 2900, 2900);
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
	operators = list_make2(window1, window2);

	/* Existing Material classification remains a conservative upper bound. */
	check_operator_quotas(make_append_stmt(branches), operators, 1900, 1900);
	assert_int_equal(material->plan.operatorMemKB, 1900);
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
	budget = PolicyAutoStatementMemForNoSpill(stmt, 1500 * 1024, 0);
	assert_int_equal(budget, 6200 * 1024);
	PolicyAutoAssignOperatorMemoryKB(stmt, budget, 0);
	assert_int_equal(stmt->planTree->operatorMemKB, 1500);
}

/* Keep the existing Material classifier separate from lifetime accounting. */
static void
test__append_unbuffered_material(void **state)
{
	List	   *branches = list_make3(make_unary_branch(T_Material),
									  make_unary_branch(T_Material),
									  make_unary_branch(T_Material));
	PlannedStmt *stmt = make_append_stmt(branches);
	ListCell   *lc;

	/* Legacy classification reserves for all three Material states, even unbuffered. */
	check_operator_quotas(stmt, NIL, 1450, 1450);
	foreach(lc, branches)
	{
		Material   *material = lfirst(lc);

		assert_int_equal(material->plan.operatorMemKB, 1450);
		material->cdb_shield_child_from_rescans = true;
	}
	/* Shielding requires a buffer even without incoming executor flags. */
	check_operator_quotas(stmt, branches, 1450, 1450);
}

static void
test__append_sort_executor_flags(void **state)
{
	const int	flags[] = {0, EXEC_FLAG_REWIND, EXEC_FLAG_BACKWARD};
	List	   *branches = list_make3(make_unary_branch(T_Sort),
									  make_unary_branch(T_Sort),
									  make_unary_branch(T_Sort));
	PlannedStmt *stmt = makeNode(PlannedStmt);
	Append	   *append = makeNode(Append);
	ListCell   *lc;
	int			i;

	append->appendplans = branches;
	stmt->planTree = (Plan *) append;
	*gp_resmanager_memory_policy_auto_fixed_mem = 100;
	for (i = 0; i < lengthof(flags); i++)
	{
		PolicyAutoAssignOperatorMemoryKB(stmt, 6000 * 1024, flags[i]);
		foreach(lc, branches)
			assert_int_equal(((Plan *) lfirst(lc))->operatorMemKB,
							 flags[i] == 0 ? 5800 : 1933);
		PolicyEagerFreeAssignOperatorMemoryKB(stmt, 6000 * 1024, flags[i]);
		foreach(lc, branches)
			assert_int_equal(((Plan *) lfirst(lc))->operatorMemKB,
							 flags[i] == 0 ? 5900 : 1966);
	}
}

static void
test__append_sort_shields_rewind(void **state)
{
	List	   *branches = list_make3(make_unary_branch(T_Sort),
									  make_unary_branch(T_Sort),
									  make_unary_branch(T_Sort));
	PlannedStmt *stmt = make_append_stmt(branches);
	uint64		budget;

	/* An unparameterized outer Sort shields its input from all three flags. */
	check_operator_quotas_flags(stmt, branches, 2900, 2950,
								EXEC_FLAG_REWIND | EXEC_FLAG_BACKWARD | EXEC_FLAG_MARK);
	budget = PolicyAutoStatementMemForNoSpill(stmt, 1500 * 1024, EXEC_FLAG_REWIND);
	assert_int_equal(budget, 3200 * 1024);
	PolicyAutoAssignOperatorMemoryKB(stmt, budget, EXEC_FLAG_REWIND);
	assert_int_equal(stmt->planTree->operatorMemKB, 1500);

	/* With parameters it passes REWIND down, so all three buffers survive. */
	stmt->planTree->allParam = bms_make_singleton(0);
	stmt->planTree->extParam = bms_make_singleton(0);
	check_operator_quotas_flags(stmt, branches, 1450, 1475, EXEC_FLAG_REWIND);
	budget = PolicyAutoStatementMemForNoSpill(stmt, 1500 * 1024, EXEC_FLAG_REWIND);
	assert_int_equal(budget, 6200 * 1024);
}

static void
test__append_sort_motion(void **state)
{
	List	   *branches = NIL;
	int			i;

	for (i = 0; i < 3; i++)
	{
		Plan	   *sort = make_unary_branch(T_Sort);
		Motion	   *motion = makeNode(Motion);

		outerPlan(motion) = outerPlan(sort);
		outerPlan(sort) = (Plan *) motion;
		branches = lappend(branches, sort);
	}
	/* A direct Motion input delays Sort cleanup independently of eflags. */
	check_operator_quotas(make_append_stmt(branches), branches, 1425, 1475);
}

static void
test__append_mixed_retained_branches(void **state)
{
	Plan	   *sort1 = make_unary_branch(T_Sort);
	Plan	   *sort2 = make_unary_branch(T_Sort);
	Plan	   *agg = make_unary_branch(T_Agg);
	List	   *branches = list_make3(sort1, agg, sort2);

	/* Reserve the aggregate plus one branch Sort, alongside the outer Sort. */
	check_operator_quotas(make_append_stmt(branches), branches, 1933, 1966);
	branches = list_make3(agg, sort1, sort2);
	check_operator_quotas(make_append_stmt(branches), branches, 1933, 1966);
}

static void
test__append_retained_below_sort(void **state)
{
	List	   *branches = NIL;
	PlannedStmt *stmt;
	ListCell   *lc;
	int			i;

	for (i = 0; i < 3; i++)
	{
		Sort	   *sort = makeNode(Sort);

		outerPlan(sort) = make_unary_branch(T_Agg);
		branches = lappend(branches, sort);
	}
	stmt = make_append_stmt(branches);
	*gp_resmanager_memory_policy_auto_fixed_mem = 100;
	/* Three retained Aggs, one reusable branch Sort, and the outer Sort. */
	PolicyAutoAssignOperatorMemoryKB(stmt, 6000 * 1024, 0);
	assert_int_equal(stmt->planTree->operatorMemKB, 1160);
	foreach(lc, branches)
		assert_int_equal(outerPlan((Plan *) lfirst(lc))->operatorMemKB, 1160);
	PolicyEagerFreeAssignOperatorMemoryKB(stmt, 6000 * 1024, 0);
	assert_int_equal(stmt->planTree->operatorMemKB, 1180);
	foreach(lc, branches)
	{
		Plan	   *sort = lfirst(lc);

		assert_int_equal(sort->operatorMemKB, 1180);
		assert_int_equal(outerPlan(sort)->operatorMemKB, 1180);
	}
}

/*
 * Enumerate branch orders independently of the quota counters.  Each branch
 * has two heavy states: every combination of Sort (released) and Agg (retained).
 * This includes both directions across a group boundary, not just Sort/Agg.
 */
static void
test__append_mixed_state_lifetimes(void **state)
{
	const int	orders[6][3] = {{0, 1, 2}, {0, 2, 1}, {1, 0, 2},
		{1, 2, 0}, {2, 0, 1}, {2, 1, 0}};
	int			mask;

	for (mask = 0; mask < 64; mask++)
	{
		List	   *branches = NIL;
		List	   *operators = NIL;
		int			retained[3] = {0};
		uint64		peak = 0;
		PlannedStmt *stmt;
		int			i;
		int			j;

		for (i = 0; i < 3; i++)
		{
			Plan	   *root = NULL;
			Plan	   *previous = NULL;

			for (j = 0; j < 2; j++)
			{
				bool		keepsMemory = (mask & (1 << (2 * i + j))) != 0;
				Plan	   *plan = make_unary_branch(keepsMemory ? T_Agg : T_Sort);

				retained[i] += keepsMemory;
				operators = lappend(operators, plan);
				if (previous == NULL)
					root = plan;
				else
					outerPlan(previous) = plan;
				previous = plan;
			}
			branches = lappend(branches, root);
		}
		for (i = 0; i < lengthof(orders); i++)
		{
			uint64		liveAfterEOF = 1; /* the parent Sort */

			for (j = 0; j < 3; j++)
			{
				peak = Max(peak, liveAfterEOF + 2);
				liveAfterEOF += retained[orders[i][j]];
			}
		}
		stmt = make_append_stmt(branches);
		check_operator_quotas(stmt, operators, 5800 / peak, 5900 / peak);
		/* The common quota fits the peak, and one more kB would not fit. */
		assert_true(stmt->planTree->operatorMemKB * peak + 100 <= 6000);
		assert_true((stmt->planTree->operatorMemKB + 1) * peak + 100 > 6000);
		assert_int_equal(PolicyAutoStatementMemForNoSpill(stmt, 1500 * 1024, 0),
						 (peak * 1500 + 200) * 1024);
	}
}

static void
test__nested_append_mixed_states(void **state)
{
	Append	   *inner = makeNode(Append);
	List	   *branches = NIL;
	List	   *operators = NIL;
	ListCell   *lc;
	int			i;

	for (i = 0; i < 3; i++)
	{
		Plan	   *root = make_unary_branch(i == 1 ? T_Agg : T_Sort);
		Plan	   *child = make_unary_branch(i == 1 ? T_Sort : T_Agg);

		outerPlan(root) = child;
		branches = lappend(branches, root);
		operators = lappend(operators, root);
		operators = lappend(operators, child);
	}
	inner->appendplans = list_make2(linitial(branches), lsecond(branches));
	branches = list_make2(inner, lthird(branches));
	/* Three retained Aggs and only one reusable Sort across both levels. */
	check_operator_quotas(make_append_stmt(branches), operators, 1140, 1160);
	foreach(lc, operators)
		assert_int_equal(((Plan *) lfirst(lc))->operatorMemKB, 1160);
}

static void
test__append_mixed_motion_boundary(void **state)
{
	List	   *branches = NIL;
	List	   *operators = NIL;
	int			i;

	for (i = 0; i < 3; i++)
	{
		Motion	   *motion = makeNode(Motion);
		Plan	   *sort = make_unary_branch(T_Sort);
		Plan	   *agg = make_unary_branch(T_Agg);

		outerPlan(motion) = sort;
		outerPlan(sort) = agg;
		branches = lappend(branches, motion);
		operators = lappend(operators, sort);
		operators = lappend(operators, agg);
	}
	/* Different senders may overlap: retain both states across the Motion. */
	check_operator_quotas(make_append_stmt(branches), operators, 814, 828);
}

static void
test__append_unfinished_nested_input(void **state)
{
	List	   *branches = NIL;
	List	   *sorts = NIL;
	int			i;

	for (i = 0; i < 3; i++)
	{
		Limit	   *limit = makeNode(Limit);
		Append	   *inner = makeNode(Append);
		Plan	   *sort1 = make_unary_branch(T_Sort);
		Plan	   *sort2 = make_unary_branch(T_Sort);

		inner->appendplans = list_make2(sort1, sort2);
		outerPlan(limit) = (Plan *) inner;
		branches = lappend(branches, limit);
		sorts = lappend(sorts, sort1);
		sorts = lappend(sorts, sort2);
	}
	/* Unknown completion of the nested Append cannot prove buffer release. */
	check_operator_quotas(make_append_stmt(branches), sorts, 800, 814);
}

static void
test__nested_append_released_sorts(void **state)
{
	Plan	   *sort1 = make_unary_branch(T_Sort);
	Plan	   *sort2 = make_unary_branch(T_Sort);
	Plan	   *sort3 = make_unary_branch(T_Sort);
	Append	   *inner = makeNode(Append);

	inner->appendplans = list_make2(sort1, sort2);
	check_operator_quotas(make_append_stmt(list_make2(inner, sort3)),
						  list_make3(sort1, sort2, sort3), 2850, 2900);
}

static void
test__append_unfinished_inputs(void **state)
{
	List	   *branches = NIL;
	List	   *sorts = NIL;
	int			i;

	for (i = 0; i < 3; i++)
	{
		Limit	   *limit = makeNode(Limit);
		Plan	   *sort = make_unary_branch(T_Sort);

		outerPlan(limit) = sort;
		branches = lappend(branches, limit);
		sorts = lappend(sorts, sort);
	}
	/* EOF of Limit does not establish that its input reached EOF. */
	check_operator_quotas(make_append_stmt(branches), sorts, 1425, 1450);
}

static void
test__append_sort_subplans(void **state)
{
	List	   *branches = NIL;
	List	   *sorts = NIL;
	PlannedStmt *stmt;
	int			i;

	for (i = 0; i < 3; i++)
	{
		Result	   *result = makeNode(Result);
		SubPlan    *subplan = makeNode(SubPlan);

		subplan->plan_id = i + 1;
		result->plan.qual = list_make1(subplan);
		branches = lappend(branches, result);
		sorts = lappend(sorts, make_unary_branch(T_Sort));
	}
	stmt = make_append_stmt(branches);
	stmt->subplans = sorts;
	/* SubPlans get REWIND even when their referencing plans have no flags. */
	check_operator_quotas(stmt, sorts, 1425, 1450);
}

static void
test__append_retained_hash_joins(void **state)
{
	int			variant;

	for (variant = 0; variant < 3; variant++)
	{
		List	   *branches = NIL;
		List	   *hashes = NIL;
		PlannedStmt *stmt;
		int			i;

		for (i = 0; i < 3; i++)
		{
			HashJoin   *join = makeNode(HashJoin);
			Hash	   *hash = makeNode(Hash);

			outerPlan(hash) = (Plan *) makeNode(SeqScan);
			outerPlan(join) = (Plan *) makeNode(SeqScan);
			innerPlan(join) = (Plan *) hash;
			if (variant == 1)
				outerPlan(join)->allParam = bms_make_singleton(0);
			else if (variant == 2)
				join->join.plan.parallel_aware = true;
			branches = lappend(branches, join);
			hashes = lappend(hashes, hash);
		}
		stmt = make_append_stmt(branches);
		if (variant == 0)
		{
			stmt->planTree->allParam = bms_make_singleton(0);
			stmt->planTree->extParam = bms_make_singleton(0);
		}
		/* Rewind, changed outer params, or parallel ownership prevent reuse. */
		check_operator_quotas_flags(stmt, hashes, 1400, 1425,
									variant == 0 ? EXEC_FLAG_REWIND : 0);
	}
}

static void
test__append_many_sort_groups(void **state)
{
	List	   *branches = NIL;
	ListCell   *lc;
	PlannedStmt *stmt;
	int			i;

	for (i = 0; i < 200; i++)
		branches = lappend(branches, make_unary_branch(T_Sort));
	stmt = make_append_stmt(branches);
	*gp_resmanager_memory_policy_auto_fixed_mem = 100;
	/* All 200 child groups reuse one budget; do not sum their fixed scans. */
	PolicyEagerFreeAssignOperatorMemoryKB(stmt, 2048 * 1024, 0);
	assert_int_equal(stmt->planTree->operatorMemKB, 974);
	foreach(lc, branches)
		assert_int_equal(((Plan *) lfirst(lc))->operatorMemKB, 974);
}

static void
test__append_sender_flags(void **state)
{
	List	   *branches = list_make3(make_unary_branch(T_Sort),
									  make_unary_branch(T_Sort),
									  make_unary_branch(T_Sort));
	PlannedStmt *stmt = make_append_stmt(branches);
	Motion	   *motion = makeNode(Motion);

	outerPlan(motion) = outerPlan(stmt->planTree);
	outerPlan(stmt->planTree) = (Plan *) motion;
	check_operator_quotas(stmt, branches, 2850, 2900);
	/* A sender can start at Motion without visiting the shielding outer Sort. */
	check_operator_quotas_flags(stmt, branches, 1425, 1450, EXEC_FLAG_REWIND);
}

static void
test__append_window_run_condition(void **state)
{
	List	   *branches = NIL;
	int			i;

	for (i = 0; i < 3; i++)
	{
		WindowAgg  *window = (WindowAgg *) make_unary_branch(T_WindowAgg);

		window->runCondition = list_make1(makeBoolConst(true, false));
		branches = lappend(branches, window);
	}
	/* A run condition can return EOF before release_partition is reached. */
	check_operator_quotas(make_append_stmt(branches), branches, 1450, 1450);
}

static void
mark_memory_context_released(void *arg)
{
	*((bool *) arg) = true;
}

/* Check each quota ERROR path without relying on process-wide memory totals. */
static void
test__operator_memory_error_cleanup(void **state)
{
	int			variant;

	for (variant = 0; variant < 3; variant++)
	{
		MemoryContext queryContext = AllocSetContextCreate(CurrentMemoryContext,
															 "quota error test", ALLOCSET_SMALL_SIZES);
		MemoryContext oldContext = MemoryContextSwitchTo(queryContext);
		MemoryContext lifetimeContext;
		MemoryContextCallback callback;
		ErrorData  *volatile error = NULL;
		bool		released = false;
		PlannedStmt *stmt;

		if (variant == 2)
		{
			Plan	   *sort = make_unary_branch(T_Sort);
			Result	   *result = makeNode(Result);

			outerPlan(result) = outerPlan(sort);
			outerPlan(sort) = (Plan *) result;
			stmt = make_append_stmt(list_make1(sort));
		}
		else
			stmt = make_append_stmt(list_make1(makeNode(SeqScan)));

		*gp_resmanager_memory_policy_auto_fixed_mem = 100;
		PG_TRY();
		{
			if (variant == 0)
				PolicyAutoAssignOperatorMemoryKB(stmt, 128 * 1024, 0);
			else
				PolicyEagerFreeAssignOperatorMemoryKB(stmt, 128 * 1024, 0);
		}
		PG_CATCH();
		{
			MemoryContextSwitchTo(oldContext);
			error = CopyErrorData();
			FlushErrorState();
		}
		PG_END_TRY();
		MemoryContextSwitchTo(oldContext);

		assert_true(error != NULL);
		assert_int_equal(error->elevel, ERROR);
		assert_string_equal(error->message, ERRMSG_GP_INSUFFICIENT_STATEMENT_MEMORY);
		FreeErrorData(error);
		for (lifetimeContext = queryContext->firstchild;
			 lifetimeContext != NULL; lifetimeContext = lifetimeContext->nextchild)
		{
			if (lifetimeContext->ident != NULL &&
				strcmp(lifetimeContext->ident, "operator memory lifetimes") == 0)
				break;
		}
		assert_true(lifetimeContext != NULL);
		assert_true(MemoryContextGetParent(lifetimeContext) == queryContext);
		callback.func = mark_memory_context_released;
		callback.arg = &released;
		MemoryContextRegisterResetCallback(lifetimeContext, &callback);
		MemoryContextDelete(queryContext);
		assert_true(released);
	}
}

#ifdef USE_ASSERT_CHECKING
/* PlanState fixtures exercise the public post-initialization assertion hook. */
static void
expect_memory_assert(QueryDesc *queryDesc)
{
	quota_assert_expected = true;
	if (setjmp(quota_assert_env) == 0)
	{
		AssertOperatorMemoryLifetimes(queryDesc);
		quota_assert_expected = false;
		fail();
	}
	quota_assert_expected = false;
}

static void
test__operator_memory_assert_sort(void **state)
{
	MemoryContext testContext = AllocSetContextCreate(CurrentMemoryContext,
															"quota Sort state test", ALLOCSET_SMALL_SIZES);
	MemoryContext oldContext = MemoryContextSwitchTo(testContext);
	PlannedStmt *stmt = makeNode(PlannedStmt);
	Result	   *result = makeNode(Result);
	Sort	   *sort = (Sort *) make_unary_branch(T_Sort);
	ResultState *resultstate = makeNode(ResultState);
	SortState  *sortstate = makeNode(SortState);
	SeqScanState *scanstate = makeNode(SeqScanState);
	EState		estate = {0};
	QueryDesc	queryDesc = {0};

	stmt->planTree = (Plan *) result;
	outerPlan(result) = (Plan *) sort;
	resultstate->ps.plan = (Plan *) result;
	outerPlanState(resultstate) = (PlanState *) sortstate;
	sortstate->ss.ps.plan = (Plan *) sort;
	outerPlanState(sortstate) = (PlanState *) scanstate;
	scanstate->ss.ps.plan = outerPlan(sort);
	queryDesc.plannedstmt = stmt;
	queryDesc.planstate = (PlanState *) resultstate;
	queryDesc.estate = &estate;
	AssertOperatorMemoryLifetimes(&queryDesc);

	/* Simulate a future Result initializer silently adding a retention flag. */
	sortstate->delayEagerFree = true;
	expect_memory_assert(&queryDesc);
	sortstate->delayEagerFree = false;
	sortstate->randomAccess = true;
	expect_memory_assert(&queryDesc);
	/* Retention predicted from the real incoming flags is permitted. */
	estate.es_top_eflags = EXEC_FLAG_REWIND;
	sortstate->delayEagerFree = true;
	AssertOperatorMemoryLifetimes(&queryDesc);
	MemoryContextSwitchTo(oldContext);
	MemoryContextDelete(testContext);
}

static void
test__operator_memory_assert_hashjoin(void **state)
{
	MemoryContext testContext = AllocSetContextCreate(CurrentMemoryContext,
															"quota HashJoin state test", ALLOCSET_SMALL_SIZES);
	MemoryContext oldContext = MemoryContextSwitchTo(testContext);
	PlannedStmt *stmt = makeNode(PlannedStmt);
	HashJoin   *join = makeNode(HashJoin);
	Hash	   *hash = makeNode(Hash);
	HashJoinState *joinstate = makeNode(HashJoinState);
	HashState  *hashstate = makeNode(HashState);
	SeqScanState *outerstate = makeNode(SeqScanState);
	SeqScanState *innerstate = makeNode(SeqScanState);
	EState		estate = {0};
	QueryDesc	queryDesc = {0};

	stmt->planTree = (Plan *) join;
	outerPlan(join) = (Plan *) makeNode(SeqScan);
	innerPlan(join) = (Plan *) hash;
	outerPlan(hash) = (Plan *) makeNode(SeqScan);
	joinstate->js.ps.plan = (Plan *) join;
	outerPlanState(joinstate) = (PlanState *) outerstate;
	innerPlanState(joinstate) = (PlanState *) hashstate;
	hashstate->ps.plan = (Plan *) hash;
	outerPlanState(hashstate) = (PlanState *) innerstate;
	outerstate->ss.ps.plan = outerPlan(join);
	innerstate->ss.ps.plan = outerPlan(hash);
	queryDesc.plannedstmt = stmt;
	queryDesc.planstate = (PlanState *) joinstate;
	queryDesc.estate = &estate;
	AssertOperatorMemoryLifetimes(&queryDesc);
	joinstate->delayEagerFree = true;
	expect_memory_assert(&queryDesc);
	joinstate->delayEagerFree = false;
	joinstate->reuse_hashtable = true;
	expect_memory_assert(&queryDesc);
	joinstate->reuse_hashtable = false;
	outerstate->ss.ps.chgParam = bms_make_singleton(0);
	expect_memory_assert(&queryDesc);
	outerPlan(join)->allParam = bms_make_singleton(0);
	AssertOperatorMemoryLifetimes(&queryDesc);
	MemoryContextSwitchTo(oldContext);
	MemoryContextDelete(testContext);
}

static void
test__operator_memory_assert_subplans(void **state)
{
	MemoryContext testContext = AllocSetContextCreate(CurrentMemoryContext,
															"quota SubPlan state test", ALLOCSET_SMALL_SIZES);
	MemoryContext oldContext = MemoryContextSwitchTo(testContext);
	PlannedStmt *stmt = makeNode(PlannedStmt);
	Result	   *result = makeNode(Result);
	SubPlan    *subplan = makeNode(SubPlan);
	Sort	   *outer = makeNode(Sort);
	Sort	   *inner = makeNode(Sort);
	ResultState *resultstate = makeNode(ResultState);
	SortState  *outerstate = makeNode(SortState);
	SortState  *innerstate = makeNode(SortState);
	EState		estate = {0};
	QueryDesc	queryDesc = {0};

	stmt->planTree = (Plan *) result;
	subplan->plan_id = 1;
	result->plan.qual = list_make1(subplan);
	stmt->subplans = list_make1(outer);
	outerPlan(outer) = (Plan *) inner;
	resultstate->ps.plan = (Plan *) result;
	outerstate->ss.ps.plan = (Plan *) outer;
	innerstate->ss.ps.plan = (Plan *) inner;
	outerPlanState(outerstate) = (PlanState *) innerstate;
	outerstate->delayEagerFree = true; /* SubPlans get REWIND. */
	outerstate->randomAccess = true;
	/* Deliberately reachable only through the executor's SubPlan list. */
	estate.es_subplanstates = list_make1(outerstate);
	queryDesc.plannedstmt = stmt;
	queryDesc.planstate = (PlanState *) resultstate;
	queryDesc.estate = &estate;
	AssertOperatorMemoryLifetimes(&queryDesc);
	innerstate->delayEagerFree = true;
	expect_memory_assert(&queryDesc);
	MemoryContextSwitchTo(oldContext);
	MemoryContextDelete(testContext);
}


#endif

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
		unit_test(test__auto_statement_memory_no_spill),
		unit_test(test__append_unbuffered_material),
		unit_test(test__append_sort_executor_flags),
		unit_test(test__append_sort_shields_rewind),
		unit_test(test__append_sort_motion),
		unit_test(test__append_mixed_retained_branches),
		unit_test(test__append_retained_below_sort),
		unit_test(test__append_mixed_state_lifetimes),
		unit_test(test__nested_append_mixed_states),
		unit_test(test__append_mixed_motion_boundary),
		unit_test(test__append_unfinished_nested_input),
		unit_test(test__nested_append_released_sorts),
		unit_test(test__append_unfinished_inputs),
		unit_test(test__append_sort_subplans),
		unit_test(test__append_retained_hash_joins),
		unit_test(test__append_many_sort_groups),
		unit_test(test__append_sender_flags),
		unit_test(test__append_window_run_condition),
		unit_test(test__operator_memory_error_cleanup),
#ifdef USE_ASSERT_CHECKING
		unit_test(test__operator_memory_assert_sort),
		unit_test(test__operator_memory_assert_hashjoin),
		unit_test(test__operator_memory_assert_subplans),
#endif
	};

	MemoryContextInit();

	return run_tests(tests);
}
