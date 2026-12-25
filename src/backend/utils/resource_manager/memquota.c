/*-------------------------------------------------------------------------
 *
 * memquota.c
 *	  Routines related to memory quota for queries.
 *
 * Portions Copyright (c) 2010, Greenplum inc
 * Portions Copyright (c) 2012-Present VMware, Inc. or its affiliates.
 *
 *
 * IDENTIFICATION
 *	    src/backend/utils/resource_manager/memquota.c
 * 
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "cdb/memquota.h"
#include "cdb/cdbllize.h"
#include "storage/lwlock.h"
#include "utils/relcache.h"
#include "utils/hsearch.h"
#include "executor/executor.h"
#include "executor/execdesc.h"
#include "nodes/nodeFuncs.h"
#include "utils/resource_manager.h"
#include "access/heapam.h"
#include "miscadmin.h"
#include "cdb/cdbvars.h"
#include "optimizer/clauses.h"
#include "optimizer/walkers.h"
#include "parser/parsetree.h"
#include "tcop/pquery.h"

ResManagerMemoryPolicy		gp_resmanager_memory_policy_default = RESMANAGER_MEMORY_POLICY_NONE;
bool						gp_log_resmanager_memory_default = false;
int							gp_resmanager_memory_policy_auto_fixed_mem_default = 100;
bool						gp_resmanager_print_operator_memory_limits_default = false;

ResManagerMemoryPolicy		*gp_resmanager_memory_policy = &gp_resmanager_memory_policy_default;
bool						*gp_log_resmanager_memory = &gp_log_resmanager_memory_default;
int							*gp_resmanager_memory_policy_auto_fixed_mem = &gp_resmanager_memory_policy_auto_fixed_mem_default;
bool						*gp_resmanager_print_operator_memory_limits = &gp_resmanager_print_operator_memory_limits_default;

/**
 * Policy Auto. This contains information that will be used by Policy AUTO
 */
typedef struct PolicyAutoContext
{
	plan_tree_base_prefix base; /* Required prefix for plan_tree_walker/mutator */
	uint64 numNonMemIntensiveOperators; /* number of non-blocking operators */
	uint64 numMemIntensiveOperators; /* number of blocking operators */
	uint64 numRetainedMemIntensiveOperators; /* still live after branch EOF */
	uint64 queryMemKB;
	HTAB *operatorMemory;
} PolicyAutoContext;

/**
 * Forward declarations.
 */
static bool PolicyAutoPrelimWalker(Node *node, PolicyAutoContext *context);
static bool PolicyAutoPrelimBranches(Append *append, PolicyAutoContext *context);
static bool	PolicyAutoAssignWalker(Node *node, PolicyAutoContext *context);
static bool IsAggMemoryIntensive(Agg *agg);
static bool IsMemoryIntensiveOperator(Node *node, PlannedStmt *stmt);

struct OperatorGroupNode;

/*
 * OperatorGroupNode
 *    Store the information regarding an operator group.
 */
typedef struct OperatorGroupNode
{
	/* The id for this group */
	uint32 groupId;

	/*
	 * The number of non-memory-intensive operators and memory-intensive
	 * operators in the group.
	 */
	uint64 numNonMemIntenseOps;
	uint64 numMemIntenseOps;
	uint64 numRetainedMemIntenseOps;

	/*
	 * The maximal number of non-memory-intensive and memory-intensive
	 * operators in all child groups of this group which might be active
	 * concurrently.
	 */
	uint64 maxNumConcNonMemIntenseOps;
	uint64 maxNumConcMemIntenseOps;
	uint64 maxNumConcRetainedMemIntenseOps;

	/* The list of child groups */
	List *childGroups;

	/* The parent group */
	struct OperatorGroupNode *parentGroup;

	/* The memory limit for this group and its child groups */
	uint64 groupMemKB;
} OperatorGroupNode;

/*
 * PolicyEagerFreeContext
 *   Store the intemediate states during the tree walking for the optimize
 * memory distribution policy.
 */
typedef struct PolicyEagerFreeContext
{
	plan_tree_base_prefix base;
	OperatorGroupNode *groupTree; /* the root of the group tree */
	OperatorGroupNode *groupNode; /* the current group node in the group tree */
	uint32 nextGroupId; /* the group id for a new group node */
	uint64 queryMemKB; /* the query memory limit */
	HTAB *operatorMemory;
} PolicyEagerFreeContext;

/*
 * Runtime flags are not stored in Plan.  Record whether a branch's quota
 * consumers will have released their storage when that branch returns EOF.
 * A pointer key also works for plans which have not been assigned node IDs.
 */
typedef struct OperatorMemoryInfo
{
	Plan	   *plan;
	bool		memoryIntensive;
	bool		releasesMemory;
	bool		releasesSubtreeMemory;
	bool		retainsSubtreeMemory;
	bool		canStartGroup;
} OperatorMemoryInfo;

typedef struct OperatorMemoryContext
{
	plan_tree_base_prefix base;
	PlannedStmt *stmt;
	HTAB	   *operators;
	Plan	   *parent;
	int			eflags;
	int			topEflags;
	bool		fullyConsumed;
	bool		releasesMemory;
	bool		hasMemory;
	bool		insideAppend;
} OperatorMemoryContext;

/*
 * Does the expression contain any ordered or DISTINCT aggregates?
 */
static bool
contain_ordered_aggs_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;

	if (IsA(node, Aggref))
	{
		Aggref	   *aggref = (Aggref *) node;

		if (aggref->aggorder || aggref->aggdistinct)
			return true;
	}
	return expression_tree_walker(node, contain_ordered_aggs_walker, context);
}

/**
 * Is an agg operator memory intensive? The following cases mean it is:
 * 1. If agg strategy is hashed or mixed (assuming that MIXED must contains hash agg)
 * 2. If targetlist or qual contains a DQA
 * 3. If there is an ordered aggregated.
 */
static bool
IsAggMemoryIntensive(Agg *agg)
{
	/* Case 1 */
	if (agg->aggstrategy == AGG_HASHED || agg->aggstrategy == AGG_MIXED)
		return true;

	/* Cases 2 & 3 */
	if (contain_ordered_aggs_walker((Node *) agg->plan.targetlist, NULL))
		return true;
	if (contain_ordered_aggs_walker((Node *) agg->plan.qual, NULL))
		return true;

	return false;
}

/*
 * IsAggBlockingOperator
 *    Return true if an Agg node is a blocking operator.
 *
 * Agg is a blocking operator when it is
 * 1. Scalar Agg
 * 2. Second stage HashAgg when streaming is on.
 * 3. First and Second stage HashAgg when streaming is off.
 */
static bool
IsAggBlockingOperator(Agg *agg)
{
	if (agg->aggstrategy == AGG_PLAIN)
	{
		return true;
	}

	return (agg->aggstrategy == AGG_HASHED && !agg->streaming);
}

/*
 * isMaterialBlockingOperator
 *     Return true if a Material node is a blocking operator.
 *
 * Material node is a blocking operator when cdb_strict is on.
 */
static bool
IsMaterialBlockingOperator(Material *material)
{
	return material->cdb_strict;
}

/*
 * IsBlockingOperator
 *     Return true when the given plan node is a blocking operator.
 */
static bool
IsBlockingOperator(Node *node)
{
	switch(nodeTag(node))
	{
		case T_BitmapIndexScan:
		case T_Hash:
		case T_Sort:
			return true;

		case T_Material:
			return IsMaterialBlockingOperator((Material *)node);

		case T_Agg:
			return IsAggBlockingOperator((Agg *)node);

		default:
			return false;
	}
}

/**
 * Is a result node memory intensive? It is if it contains function calls.
 */
bool
IsResultMemoryIntensive(Result *res)
{

	List *funcNodes = extract_nodes(NULL /* glob */,
			(Node *) ((Plan *) res)->targetlist, T_FuncExpr);

	int nFuncExpr = list_length(funcNodes);
	/* Shallow free of the funcNodes list */
	list_free(funcNodes);
	funcNodes = NIL;
	if (nFuncExpr == 0)
	{
		/* No function expressions, not memory intensive */
		return false;
	}
	else
	{
		return true;
	}
}

/**
 * Is an operator memory intensive?
 */
static bool
IsMemoryIntensiveOperator(Node *node, PlannedStmt *stmt)
{
	Assert(is_plan_node(node));
	switch(nodeTag(node))
	{
		case T_Material:
		case T_Sort:
		case T_IncrementalSort:
		case T_ShareInputScan:
		case T_Hash:
		case T_BitmapIndexScan:
		case T_WindowAgg:
		case T_WindowHashAgg:
		case T_TableFunctionScan:
		case T_FunctionScan:
			return true;
		case T_Agg:
			{
				Agg *agg = (Agg *) node;
				return IsAggMemoryIntensive(agg);
			}
		case T_Result:
			{
				Result *res = (Result *) node;
				return IsResultMemoryIntensive(res);
			}
		default:
			return false;
	}
}

/* Follow the executor's propagation of the flags that keep buffers alive. */
static int
OperatorMemoryFlags(Plan *plan, OperatorMemoryContext *context)
{
	Plan	   *parent = context->parent;
	int			eflags = context->eflags;
	const int	retentionFlags = EXEC_FLAG_REWIND | EXEC_FLAG_BACKWARD | EXEC_FLAG_MARK;

	if (parent != NULL)
	{
		switch (nodeTag(parent))
		{
			case T_Sort:
			case T_Material:
				eflags &= ~(EXEC_FLAG_BACKWARD | EXEC_FLAG_MARK);
				if (parent->allParam == NULL || parent->extParam == NULL)
					eflags &= ~EXEC_FLAG_REWIND;
				break;
			case T_Agg:
				if (((Agg *) parent)->aggstrategy == AGG_HASHED)
					eflags &= ~EXEC_FLAG_REWIND;
				break;
			case T_NestLoop:
				/* ExecInitNestLoop passes the modified flags to both inputs. */
				if (((NestLoop *) parent)->nestParams == NIL)
					eflags |= EXEC_FLAG_REWIND;
				else
					eflags &= ~EXEC_FLAG_REWIND;
				break;
			case T_MergeJoin:
				if (plan == innerPlan(parent))
				{
					MergeJoin  *join = (MergeJoin *) parent;

					if (join->join.prefetch_inner)
						eflags |= EXEC_FLAG_REWIND;
					if (!join->skip_mark_restore)
						eflags |= EXEC_FLAG_MARK;
				}
				break;
			case T_RecursiveUnion:
				if (plan == innerPlan(parent))
					eflags |= EXEC_FLAG_REWIND;
				break;
			case T_SetOp:
				if (((SetOp *) parent)->strategy == SETOP_HASHED)
					eflags &= ~EXEC_FLAG_REWIND;
				break;
			case T_ShareInputScan:
				eflags &= ~(EXEC_FLAG_BACKWARD | EXEC_FLAG_MARK);
				break;
			case T_Motion:

				/*
				 * A pruned sender slice starts at Motion with top-level
				 * flags.
				 */
				eflags |= context->topEflags;
				break;
			case T_Append:
			case T_MergeAppend:
			case T_Result:
			case T_ProjectSet:
			case T_SubqueryScan:
			case T_Unique:
			case T_Hash:
			case T_HashJoin:
			case T_WindowAgg:
			case T_IncrementalSort:
			case T_Limit:
			case T_Gather:
			case T_GatherMerge:
			case T_Sequence:
			case T_BitmapHeapScan:
			case T_BitmapAnd:
			case T_BitmapOr:
			case T_Memoize:
				break;
			default:

				/*
				 * Do not assume how an unhandled executor node uses its
				 * input.
				 */
				eflags |= retentionFlags;
				break;
		}
	}

	if (IsA(plan, Material) &&
		(((Material *) plan)->cdb_strict ||
		 ((Material *) plan)->cdb_shield_child_from_rescans ||
		 (outerPlan(plan) != NULL && IsA(outerPlan(plan), Motion))))
		eflags |= EXEC_FLAG_REWIND;

	return eflags;
}

/* Does completion of the containing branch imply EOF of this input? */
static bool
OperatorInputIsConsumed(Plan *plan, OperatorMemoryContext *context)
{
	Plan	   *parent = context->parent;

	if (parent == NULL)
		return context->fullyConsumed;

	switch (nodeTag(parent))
	{
		case T_Append:
			/* An unfinished Append can leave its active branch unfinished too. */
			return context->fullyConsumed;
		case T_Sort:
		case T_Hash:

			/*
			 * Building either buffer consumes the input before returning
			 * rows.
			 */
			return true;
		case T_Motion:
			/*
			 * Analyze reuse within the sender independently.  At the Motion
			 * boundary its whole footprint is retained for the receiver.
			 */
			return true;
		case T_Material:
			return ((Material *) parent)->cdb_strict || context->fullyConsumed;
		case T_Agg:
			return IsAggBlockingOperator((Agg *) parent) || context->fullyConsumed;
		case T_Result:
		case T_ProjectSet:
		case T_SubqueryScan:
		case T_Unique:
		case T_MergeAppend:
			return context->fullyConsumed;
		case T_WindowAgg:
			return context->fullyConsumed && ((WindowAgg *) parent)->runCondition == NIL;
		default:

			/*
			 * In particular, Limit and joins can stop without exhausting
			 * inputs.
			 */
			return false;
	}
}

static bool
OperatorReleasesMemory(Plan *plan, int eflags, bool fullyConsumed,
					   OperatorMemoryContext *context)
{
	Plan	   *parent = context->parent;

	switch (nodeTag(plan))
	{
		case T_Sort:
			return fullyConsumed &&
				(eflags & (EXEC_FLAG_REWIND | EXEC_FLAG_BACKWARD | EXEC_FLAG_MARK)) == 0 &&
				!(outerPlan(plan) != NULL && IsA(outerPlan(plan), Motion));
		case T_Hash:

			/*
			 * HashJoin owns the table and decides whether it can be
			 * destroyed.
			 */
			return parent != NULL && IsA(parent, HashJoin) &&
				plan == innerPlan(parent) && context->fullyConsumed &&
				(eflags & EXEC_FLAG_REWIND) == 0 && !parent->parallel_aware &&
				!plan->parallel_aware && parent->allParam == NULL &&
				parent->extParam == NULL &&
				outerPlan(parent) != NULL && outerPlan(parent)->allParam == NULL &&
				outerPlan(parent)->extParam == NULL;
		case T_BitmapIndexScan:
			/* The bitmap is released by its consumer, not by the index scan. */
			return parent != NULL && IsA(parent, BitmapHeapScan) &&
				context->fullyConsumed && !parent->parallel_aware;
		case T_WindowAgg:
			return fullyConsumed && ((WindowAgg *) plan)->runCondition == NIL;
		default:
			return false;
	}
}

static bool
OperatorMemoryWalker(Node *node, void *ctx)
{
	OperatorMemoryContext *context = ctx;
	OperatorMemoryContext childContext;
	OperatorMemoryInfo *info;
	Plan	   *plan;
	bool		found;
	bool		memoryIntensive;
	bool		releasesOwnMemory;
	bool		releasesMemory;
	bool		retainsSubtreeMemory;
	int			eflags;
	bool		fullyConsumed;

	if (node == NULL)
		return false;

	check_stack_depth();

	if (IsA(node, SubPlan))
	{
		/* InitPlan initializes every SubPlan with REWIND, independently. */
		childContext = *context;
		childContext.parent = NULL;
		childContext.eflags = (context->eflags & ~(EXEC_FLAG_BACKWARD | EXEC_FLAG_MARK)) |
			EXEC_FLAG_REWIND;
		childContext.fullyConsumed = false;
		childContext.releasesMemory = true;
		childContext.hasMemory = false;
		plan_tree_walker(node, OperatorMemoryWalker, &childContext, true);
		context->releasesMemory &= childContext.releasesMemory;
		context->hasMemory |= childContext.hasMemory;
		return false;
	}

	if (!is_plan_node(node))
		return plan_tree_walker(node, OperatorMemoryWalker, context, true);

	plan = (Plan *) node;
	eflags = OperatorMemoryFlags(plan, context);
	fullyConsumed = OperatorInputIsConsumed(plan, context);
	memoryIntensive = IsMemoryIntensiveOperator(node, context->stmt);

	childContext = *context;
	childContext.parent = plan;
	childContext.eflags = eflags;
	childContext.fullyConsumed = fullyConsumed;
	childContext.releasesMemory = true;
	childContext.hasMemory = false;
	childContext.insideAppend |= IsA(plan, Append) || IsA(plan, MergeAppend);
	plan_tree_walker(node, OperatorMemoryWalker, &childContext, true);

	releasesOwnMemory = !memoryIntensive ||
		OperatorReleasesMemory(plan, eflags, fullyConsumed, context);
	releasesMemory = childContext.releasesMemory && releasesOwnMemory;
	/*
	 * An enclosing Limit can leave the active Append branch unfinished, and
	 * sender slices need not execute in the receiver Append's branch order.
	 */
	retainsSubtreeMemory = (IsA(plan, Append) && !fullyConsumed) || IsA(plan, Motion);
	if (retainsSubtreeMemory)
		releasesMemory = false;

	info = hash_search(context->operators, &plan, HASH_ENTER, &found);
	if (!found)
	{
		info->memoryIntensive = memoryIntensive;
		info->releasesMemory = releasesOwnMemory;
		info->releasesSubtreeMemory = releasesMemory;
		info->retainsSubtreeMemory = retainsSubtreeMemory;
		/*
		 * An enclosing Append can revisit the parent's build phase while
		 * previous branches and the parent still hold memory.  Keep every
		 * heavy state in those branches in one group; only a frontier root
		 * with no heavy descendants can start a separate leaf group.
		 */
		info->canStartGroup = !context->insideAppend || !childContext.hasMemory;
	}
	else
	{
		/* A shared SubPlan must be safe in every context that references it. */
		info->memoryIntensive |= memoryIntensive;
		info->releasesMemory &= releasesOwnMemory;
		info->releasesSubtreeMemory &= releasesMemory;
		info->retainsSubtreeMemory |= retainsSubtreeMemory;
		info->canStartGroup &= !context->insideAppend || !childContext.hasMemory;
	}
	context->releasesMemory &= info->releasesSubtreeMemory;
	context->hasMemory |= memoryIntensive || childContext.hasMemory;
	return false;
}

static HTAB *
BuildOperatorMemoryInfo(PlannedStmt *stmt, int eflags)
{
	OperatorMemoryContext context = {0};
	HASHCTL		ctl = {0};

	ctl.keysize = sizeof(Plan *);
	ctl.entrysize = sizeof(OperatorMemoryInfo);
	/* Quota assignment can ERROR before reaching hash_destroy(). */
	ctl.hcxt = CurrentMemoryContext;
	context.operators = hash_create("operator memory lifetimes", 128, &ctl,
									HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	exec_init_plan_tree_base(&context.base, stmt);
	context.stmt = stmt;
	context.eflags = eflags;
	context.topEflags = eflags;
	context.fullyConsumed = true;
	context.releasesMemory = true;
	OperatorMemoryWalker((Node *) stmt->planTree, &context);
	return context.operators;
}

static OperatorMemoryInfo *
GetOperatorMemoryInfo(Node *node, HTAB *operators)
{
	Plan	   *plan = (Plan *) node;
	OperatorMemoryInfo *info = hash_search(operators, &plan, HASH_FIND, NULL);

	Assert(info != NULL);
	return info;
}

#ifdef USE_ASSERT_CHECKING
/*
 * Check the flag-based predictions against initialized executor states.  A
 * new retention flag in ExecInit* must not silently make quota reuse unsafe.
 * Some initialized SubPlans need not be referenced by this slice's plan tree;
 * check only nodes for which the quota walk made a prediction.
 */
static bool
AssertOperatorMemoryState(PlanState *planstate, void *context)
{
	HTAB	   *operators = context;
	OperatorMemoryInfo *info;
	Plan	   *plan;

	if (planstate == NULL)
		return false;

	plan = planstate->plan;
	info = hash_search(operators, &plan, HASH_FIND, NULL);
	if (info != NULL)
	{
		if (IsA(planstate, SortState) && info->releasesMemory)
		{
			SortState  *sort = (SortState *) planstate;

			Assert(!sort->delayEagerFree);
			Assert(!sort->randomAccess);
		}
		else if (IsA(planstate, HashJoinState) && innerPlanState(planstate) != NULL)
		{
			HashJoinState *join = (HashJoinState *) planstate;
			Plan	   *hash = innerPlanState(planstate)->plan;
			OperatorMemoryInfo *hashInfo = hash_search(operators, &hash, HASH_FIND, NULL);

			if (hashInfo != NULL && hashInfo->releasesMemory)
			{
				Assert(IsA(innerPlanState(planstate), HashState));
				Assert(!join->delayEagerFree);
				Assert(!join->reuse_hashtable);
				Assert(outerPlanState(planstate) != NULL);
				Assert(outerPlanState(planstate)->chgParam == NULL);
			}
		}
	}

	return planstate_tree_walker(planstate, AssertOperatorMemoryState, context);
}

void
AssertOperatorMemoryLifetimes(QueryDesc *queryDesc)
{
	EState	   *estate = queryDesc->estate;
	HTAB	   *operators = BuildOperatorMemoryInfo(queryDesc->plannedstmt,
													 estate->es_top_eflags);
	ListCell   *lc;

	AssertOperatorMemoryState(queryDesc->planstate, operators);
	foreach(lc, estate->es_subplanstates)
		AssertOperatorMemoryState(lfirst(lc), operators);
	hash_destroy(operators);
}
#endif

/*
 * RunsBranchesOneAtATime
 *    Return true if the given node runs its branches one after another.
 *
 * Reserve fixed memory for non-memory-intensive operators in only the largest
 * branch.  Otherwise a table with hundreds of partitions needs tens of
 * megabytes just to start a query.  Count all memory-intensive states retained
 * after EOF, plus the largest reusable footprint of any branch.  A retained
 * HashAggregate does not prevent reuse of a sibling branch's freed Sort buffer.
 *
 * This holds for an Append.  Asynchronous branches run together, and a
 * MergeAppend reads all branches at once, so those do not count.
 */
static bool
RunsBranchesOneAtATime(Node *node)
{
	return IsA(node, Append) && ((Append *) node)->nasyncplans == 0;
}

/*
 * IsRootOperatorInGroup
 *    Return true if the given node is the root operator in an operator group.
 *
 * A node can be a root operator in a group if it satisfies the following three
 * conditions:
 * (1) a Plan node.
 * (2) a Blocking operator.
 * (3) not rescan required (no external parameters).
 *
 * Inside Append, do not split off further heavy descendants: their build
 * phases can overlap the buffers accumulated by earlier Append branches.
 */
static bool
IsRootOperatorInGroup(Node *node, HTAB *operators)
{
	return (is_plan_node(node) && IsBlockingOperator(node) &&
			((Plan *)(node))->extParam == NULL &&
			GetOperatorMemoryInfo(node, operators)->canStartGroup);
}

/**
 * This walker counts the number of memory intensive and non-memory intensive operators
 * in a plan.
 */

static bool PolicyAutoPrelimWalker(Node *node, PolicyAutoContext *context);
static bool PolicyAutoAssignWalker(Node *node, PolicyAutoContext *context);
static bool PolicyEagerFreePrelimWalker(Node *node, PolicyEagerFreeContext *context);
static bool PolicyEagerFreeAssignWalker(Node *node, PolicyEagerFreeContext *context);

static bool PolicyAutoPrelimWalker_adapter(Node *node, void *context);
static bool PolicyAutoAssignWalker_adapter(Node *node, void *context);
static bool PolicyEagerFreePrelimWalker_adapter(Node *node, void *context);
static bool PolicyEagerFreeAssignWalker_adapter(Node *node, void *context);

static bool PolicyAutoPrelimWalker(Node *node, PolicyAutoContext *context)
{
	uint64		baseMemIntense = context->numMemIntensiveOperators;
	uint64		baseRetainedMemIntense = context->numRetainedMemIntensiveOperators;
	OperatorMemoryInfo *info = NULL;
	bool		result;

	if (node == NULL)
	{
		return false;
	}

	Assert(context);
	if (is_plan_node(node))
	{
		info = GetOperatorMemoryInfo(node, context->operatorMemory);
		if (info->memoryIntensive)
		{
			context->numMemIntensiveOperators++;
			if (!info->releasesMemory)
				context->numRetainedMemIntensiveOperators++;
		}
		else
		{
			context->numNonMemIntensiveOperators++;
		}
	}

	if (RunsBranchesOneAtATime(node))
		result = PolicyAutoPrelimBranches((Append *) node, context);
	else
		result = plan_tree_walker(node, PolicyAutoPrelimWalker_adapter, context, true);

	if (info != NULL && info->retainsSubtreeMemory)
		context->numRetainedMemIntensiveOperators = baseRetainedMemIntense +
			context->numMemIntensiveOperators - baseMemIntense;

	return result;
}

/*
 * PolicyAutoPrelimBranches
 *    Sum retained states, and take the maximum of the reusable states within
 *    each branch.  Splitting the states, rather than classifying whole branches,
 *    also permits reuse in mixed branches such as Sort over HashAggregate.
 *    This is an order-independent upper bound, not an exact execution schedule.
 *    Continue to reserve fixed memory for only the largest branch.
 *    See RunsBranchesOneAtATime().
 */
static bool
PolicyAutoPrelimBranches(Append *append, PolicyAutoContext *context)
{
	uint64		baseMemIntense;
	uint64		baseRetainedMemIntense;
	uint64		baseNonMemIntense;
	uint64		retainedMemIntense = 0;
	uint64		maxReleasedMemIntense = 0;
	uint64		maxNonMemIntense = 0;
	ListCell   *lc;

	if (walk_plan_node_fields((Plan *) append, PolicyAutoPrelimWalker_adapter, context))
		return true;

	baseMemIntense = context->numMemIntensiveOperators;
	baseRetainedMemIntense = context->numRetainedMemIntensiveOperators;
	baseNonMemIntense = context->numNonMemIntensiveOperators;

	foreach(lc, append->appendplans)
	{
		Node	   *branch = lfirst(lc);
		uint64		branchMemIntense;
		uint64		branchRetainedMemIntense;

		context->numMemIntensiveOperators = baseMemIntense;
		context->numRetainedMemIntensiveOperators = baseRetainedMemIntense;
		context->numNonMemIntensiveOperators = baseNonMemIntense;

		if (PolicyAutoPrelimWalker(branch, context))
			return true;

		branchMemIntense = context->numMemIntensiveOperators - baseMemIntense;
		branchRetainedMemIntense = context->numRetainedMemIntensiveOperators - baseRetainedMemIntense;
		Assert(branchRetainedMemIntense <= branchMemIntense);
		retainedMemIntense += branchRetainedMemIntense;
		maxReleasedMemIntense = Max(maxReleasedMemIntense,
									branchMemIntense - branchRetainedMemIntense);
		maxNonMemIntense = Max(maxNonMemIntense,
							   context->numNonMemIntensiveOperators - baseNonMemIntense);
	}

	context->numMemIntensiveOperators = baseMemIntense + retainedMemIntense + maxReleasedMemIntense;
	context->numRetainedMemIntensiveOperators = baseRetainedMemIntense + retainedMemIntense;
	context->numNonMemIntensiveOperators = baseNonMemIntense + maxNonMemIntense;

	return false;
}

/**
 * This walker assigns specific amount of memory to each operator in a plan.
 * It allocates a fixed size to each non-memory intensive operator and distributes
 * the rest among memory intensive operators.
 */
static bool PolicyAutoAssignWalker(Node *node, PolicyAutoContext *context)
{
	const uint64 nonMemIntenseOpMemKB = (uint64) (*gp_resmanager_memory_policy_auto_fixed_mem);

	if (node == NULL)
	{
		return false;
	}

	Assert(context);

	if (is_plan_node(node))
	{
		Plan *planNode = (Plan *) node;

		/**
		 * If the operator is not a memory intensive operator, give it fixed amount of memory.
		 */
		if (!GetOperatorMemoryInfo(node, context->operatorMemory)->memoryIntensive)
		{
			planNode->operatorMemKB = nonMemIntenseOpMemKB;
		}
		else
		{
			planNode->operatorMemKB = (uint64) ( (double) context->queryMemKB
					- (double) context->numNonMemIntensiveOperators * nonMemIntenseOpMemKB)
					/ context->numMemIntensiveOperators;
		}

		Assert(planNode->operatorMemKB > 0);

		if (LogResManagerMemory())
		{
			elog(GP_RESMANAGER_MEMORY_LOG_LEVEL, "assigning plan node memory = %dKB", (int )planNode->operatorMemKB);
		}
	}
	return plan_tree_walker(node, PolicyAutoAssignWalker_adapter, context, true);
}

/**
 * Main entry point for memory quota policy AUTO. It counts how many operators
 * there are in a plan. It walks the plan again and allocates a fixed amount to every non-memory intensive operators.
 * It distributes the rest of the memory available to other operators.
 */
void PolicyAutoAssignOperatorMemoryKB(PlannedStmt *stmt, uint64 memAvailableBytes, int eflags)
{
	PolicyAutoContext ctx;
	exec_init_plan_tree_base(&ctx.base, stmt);
	ctx.queryMemKB = (uint64) (memAvailableBytes / 1024);
	ctx.numMemIntensiveOperators = 0;
	ctx.numRetainedMemIntensiveOperators = 0;
	ctx.numNonMemIntensiveOperators = 0;
	ctx.operatorMemory = BuildOperatorMemoryInfo(stmt, eflags);

#ifdef USE_ASSERT_CHECKING
	bool result =
#endif
			 PolicyAutoPrelimWalker((Node *) stmt->planTree, &ctx);

	Assert(!result);
	Assert(ctx.numMemIntensiveOperators + ctx.numNonMemIntensiveOperators > 0);

	if (ctx.queryMemKB <= ctx.numNonMemIntensiveOperators * (*gp_resmanager_memory_policy_auto_fixed_mem))
	{
		elog(ERROR, ERRMSG_GP_INSUFFICIENT_STATEMENT_MEMORY);
	}

#ifdef USE_ASSERT_CHECKING
	result =
#endif
			 PolicyAutoAssignWalker((Node *) stmt->planTree, &ctx);

	Assert(!result);
	hash_destroy(ctx.operatorMemory);
}

/*
 * What should be query mem such that memory intensive operators get a certain
 * minimum amount of memory.  Return value is in bytes.
 */
uint64
PolicyAutoStatementMemForNoSpill(PlannedStmt *stmt, uint64 minOperatorMem, int eflags)
{
	Assert(stmt);
	Assert(minOperatorMem > 0);

	const uint64 nonMemIntenseOpMem = ((uint64) (*gp_resmanager_memory_policy_auto_fixed_mem) * 1024);

	PolicyAutoContext ctx;
	exec_init_plan_tree_base(&ctx.base, stmt);
	ctx.queryMemKB = (uint64) (stmt->query_mem / 1024);
	ctx.numMemIntensiveOperators = 0;
	ctx.numRetainedMemIntensiveOperators = 0;
	ctx.numNonMemIntensiveOperators = 0;
	ctx.operatorMemory = BuildOperatorMemoryInfo(stmt, eflags);

#ifdef USE_ASSERT_CHECKING
	bool result =
#endif
		PolicyAutoPrelimWalker((Node *) stmt->planTree, &ctx);

	Assert(!result);
	Assert(ctx.numMemIntensiveOperators + ctx.numNonMemIntensiveOperators > 0);

	/*
	 * Right now, the inverse is straightforward.
	 * TODO: Siva - employ binary search to find the right value.
	 */
	uint64 requiredStatementMem = ctx.numNonMemIntensiveOperators * nonMemIntenseOpMem
									+ ctx.numMemIntensiveOperators * minOperatorMem;

	hash_destroy(ctx.operatorMemory);
	return requiredStatementMem;
}

/*
 * CreateOperatorGroup
 *    create a new operator group with a specified id.
 */
static OperatorGroupNode *
CreateOperatorGroupNode(uint32 groupId, OperatorGroupNode *parentGroup)
{
	OperatorGroupNode *node = palloc0(sizeof(OperatorGroupNode));
	node->groupId = groupId;
	node->parentGroup = parentGroup;

	return node;
}

/*
 * IncrementOperatorCount
 *    Increment the count of operators in the current group based
 * on the type of the operator.
 */
static void
IncrementOperatorCount(Node *node, OperatorGroupNode *groupNode, HTAB *operators)
{
	Assert(node != NULL);
	Assert(groupNode != NULL);

	if (GetOperatorMemoryInfo(node, operators)->memoryIntensive)
	{
		groupNode->numMemIntenseOps++;
		if (!GetOperatorMemoryInfo(node, operators)->releasesMemory)
			groupNode->numRetainedMemIntenseOps++;
	}
	else
	{
		groupNode->numNonMemIntenseOps++;
	}
}

/*
 * GetParentOperatorNode
 *    Return the parent operator group for a given group.
 */
static OperatorGroupNode *
GetParentOperatorGroup(OperatorGroupNode *groupNode)
{
	Assert(groupNode != NULL);
	return groupNode->parentGroup;
}


/*
 * CreateOperatorGroupForOperator
 *    create an operator group for a given operator node if the given operator node
 * is a potential root of an operator group.
 */
static OperatorGroupNode *
CreateOperatorGroupForOperator(Node *node,
							   PolicyEagerFreeContext *context)
{
	Assert(is_plan_node(node));

	OperatorGroupNode *groupNode = context->groupNode;

	/*
	 * If the group tree has not been built, we create the first operator
	 * group here.
	 */
	if (context->groupTree == NULL)
	{
		groupNode = CreateOperatorGroupNode(context->nextGroupId, NULL);
		Assert(groupNode != NULL);

		context->groupTree = groupNode;
		context->groupTree->groupMemKB = context->queryMemKB;
		context->nextGroupId++;
	}

	/*
	 * If this node is a potential root of an operator group, this means that
	 * the current group ends, and a new group starts. we create a new operator
	 * group.
	 */
	else if (IsRootOperatorInGroup(node, context->operatorMemory))
	{
		Assert(groupNode != NULL);

		OperatorGroupNode *parentGroupNode = groupNode;
		groupNode = CreateOperatorGroupNode(context->nextGroupId, groupNode);
		if (parentGroupNode != NULL)
		{
			parentGroupNode->childGroups = lappend(parentGroupNode->childGroups, groupNode);
		}
		context->nextGroupId++;
	}

	return groupNode;
}

/*
 * FindOperatorGroupForOperator
 *   find the operator group for a given operator node that is the root operator
 * of the returning group.
 */
static OperatorGroupNode *
FindOperatorGroupForOperator(Node *node,
							 PolicyEagerFreeContext *context)
{
	Assert(is_plan_node(node));
	Assert(context->groupTree != NULL);

	OperatorGroupNode *groupNode = context->groupNode;

	/*
	 * If this is the beginning of the walk (or the current group is NULL),
	 * this operator node belongs to the first operator group.
	 */
	if (groupNode == NULL)
	{
		groupNode = context->groupTree;
		context->nextGroupId++;
	}

	/*
	 * If this operator is a potential root of an operator group, this means
	 * the current group ends, and a new group start. We find the group that
	 * has this node as its root.
	 */
	else if (IsRootOperatorInGroup(node, context->operatorMemory))
	{
		Assert(context->groupNode != NULL);

		ListCell *lc = NULL;
		OperatorGroupNode *childGroup = NULL;
		foreach(lc, context->groupNode->childGroups)
		{
			childGroup = (OperatorGroupNode *)lfirst(lc);
			if (childGroup->groupId == context->nextGroupId)
			{
				break;
			}
		}

		Assert(childGroup != NULL);
		groupNode = childGroup;
		context->nextGroupId++;
	}

	return groupNode;
}

/*
 * ComputeAvgMemKBForMemIntenseOp
 *    Compute the average memory limit for each memory-intensive operators
 * in a given group.
 *
 * If there is no memory-intensive operators in this group, return 0.
 */
static uint64
ComputeAvgMemKBForMemIntenseOp(OperatorGroupNode *groupNode)
{
	if (groupNode->numMemIntenseOps == 0)
	{
		return 0;
	}

	const uint64 nonMemIntenseOpMemKB = (uint64)(*gp_resmanager_memory_policy_auto_fixed_mem);

	return (((double)groupNode->groupMemKB -
			 (double)groupNode->numNonMemIntenseOps * nonMemIntenseOpMemKB) /
			groupNode->numMemIntenseOps);
}

/*
 * ComputeMemLimitForChildGroups
 *    compute the query memory limit for all child groups of a given
 * parent group if it has not been computed before.
 */
static void
ComputeMemLimitForChildGroups(OperatorGroupNode *parentGroupNode)
{
	Assert(parentGroupNode != NULL);

	/* These counts already account for sequential Append child groups. */
	uint64 totalNumMemIntenseOps = parentGroupNode->maxNumConcMemIntenseOps;
	uint64 totalNumNonMemIntenseOps = parentGroupNode->maxNumConcNonMemIntenseOps;

	ListCell *lc;
	foreach(lc, parentGroupNode->childGroups)
	{
		OperatorGroupNode *childGroup = (OperatorGroupNode *)lfirst(lc);

		/*
		 * If the memory limit has been computed, then we are done.
		 */
		if (childGroup->groupMemKB != 0)
		{
			return;
		}
	}

	const uint64 nonMemIntenseOpMemKB = (uint64)(*gp_resmanager_memory_policy_auto_fixed_mem);

	foreach(lc, parentGroupNode->childGroups)
	{
		OperatorGroupNode *childGroup = (OperatorGroupNode *)lfirst(lc);

		Assert(childGroup->groupMemKB == 0);

		if (parentGroupNode->groupMemKB < totalNumNonMemIntenseOps * nonMemIntenseOpMemKB)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INSUFFICIENT_RESOURCES),
					 errmsg("insufficient memory reserved for statement")));
		}

		double memIntenseOpMemKB = 0;
		if (totalNumMemIntenseOps > 0)
		{
			memIntenseOpMemKB =
				((double)(parentGroupNode->groupMemKB -
						  totalNumNonMemIntenseOps * nonMemIntenseOpMemKB)) /
				((double)totalNumMemIntenseOps);
		}

		Assert(parentGroupNode->groupMemKB > 0);

		/*
		 * MPP-23130
		 * In memory policy eager free, scaleFactor is used to balance memory allocated to
		 * each child group based on the number of memory-intensive and non-memory-intensive
		 * operators they have. The calculation of scaleFactor is as follows:
		 * scaleFactor = (memIntensiveOpMem *
		 *               Max(childGroup->maxNumConcMemIntenseOps, childGroup->numMemIntenseOps)
		 *              + nonMemIntenseOpMemKB *
		 *               Max(childGroup->maxNumConcNonMemIntenseOps, childGroup->numNonMemIntenseOps))
		 *               / parentGroupNode->groupMemKB
		 * Child group's memory: childGroup->groupMemKB = scaleFactor * parentGroupNode->groupMemKB,
		 * which is the denominator of the scaleFactor formula.
		 */
		childGroup->groupMemKB = (uint64) (memIntenseOpMemKB *
				  	  	  	  	  	  	  Max(childGroup->maxNumConcMemIntenseOps, childGroup->numMemIntenseOps) +
				  	  	  	  	  	  	  nonMemIntenseOpMemKB *
				  	  	  	  	  	  	  Max(childGroup->maxNumConcNonMemIntenseOps, childGroup->numNonMemIntenseOps));
	}
}

/*
 * PolicyEagerFreePrelimWalker
 *    Walk the plan tree to build a group tree by dividing the plan tree
 * into several groups, each of which has a block operator as its border
 * node (except for the leaves of the leave groups). At the same time,
 * we collect some stats information about operators in each group.
 */
static bool PolicyEagerFreePrelimBranches(Append *append,
										  PolicyEagerFreeContext *context);

static bool
PolicyEagerFreePrelimWalker(Node *node, PolicyEagerFreeContext *context)
{
	OperatorMemoryInfo *info = NULL;
	uint64		baseMemIntense = 0;
	uint64		baseRetainedMemIntense = 0;
	uint64		baseChildMemIntense = 0;
	uint64		baseRetainedChildMemIntense = 0;

	if (node == NULL)
	{
		return false;
	}

	Assert(context);

	OperatorGroupNode *parentGroupNode = NULL;
	bool isTopPlanNode = false;

	if (is_plan_node(node))
	{
		if (context->groupTree == NULL)
		{
			isTopPlanNode = true;
		}

		context->groupNode = CreateOperatorGroupForOperator(node, context);
		Assert(context->groupNode != NULL);
		info = GetOperatorMemoryInfo(node, context->operatorMemory);
		baseMemIntense = context->groupNode->numMemIntenseOps;
		baseRetainedMemIntense = context->groupNode->numRetainedMemIntenseOps;
		baseChildMemIntense = context->groupNode->maxNumConcMemIntenseOps;
		baseRetainedChildMemIntense = context->groupNode->maxNumConcRetainedMemIntenseOps;

		IncrementOperatorCount(node, context->groupNode, context->operatorMemory);

		/*
		 * We also increment the parent group's counter if this node
		 * is the root node in a new group.
		 */
		parentGroupNode = GetParentOperatorGroup(context->groupNode);
		if (IsRootOperatorInGroup(node, context->operatorMemory) && parentGroupNode != NULL)
		{
			IncrementOperatorCount(node, parentGroupNode, context->operatorMemory);
		}
	}

	bool result;

	if (is_plan_node(node) && RunsBranchesOneAtATime(node))
		result = PolicyEagerFreePrelimBranches((Append *) node, context);
	else
		result = plan_tree_walker(node, PolicyEagerFreePrelimWalker_adapter, context, true);
	Assert(!result);

	if (info != NULL && info->retainsSubtreeMemory)
	{
		context->groupNode->numRetainedMemIntenseOps = baseRetainedMemIntense +
			context->groupNode->numMemIntenseOps - baseMemIntense;
		context->groupNode->maxNumConcRetainedMemIntenseOps = baseRetainedChildMemIntense +
			context->groupNode->maxNumConcMemIntenseOps - baseChildMemIntense;
	}

	/*
	 * If this node is the top node in a group, at this point, we should have all info about
	 * its child groups. We then calculate the maximum number of potential concurrently
	 * active memory-intensive operators and non-memory-intensive operators in all
	 * child groups.
	 */
	if (isTopPlanNode || IsRootOperatorInGroup(node, context->operatorMemory))
	{
		Assert(context->groupNode != NULL);

		/*
		 * Add this child's footprint while walking, so an enclosing Append
		 * can combine the footprints of its branches using their lifetimes.
		 * The childGroups list itself stays in traversal order for assignment.
		 */
		if (parentGroupNode != NULL)
		{
			OperatorGroupNode *childGroup = context->groupNode;
			uint64		childMemIntense =
				Max(childGroup->maxNumConcMemIntenseOps, childGroup->numMemIntenseOps);

			parentGroupNode->maxNumConcNonMemIntenseOps +=
				Max(childGroup->maxNumConcNonMemIntenseOps, childGroup->numNonMemIntenseOps);
			parentGroupNode->maxNumConcMemIntenseOps += childMemIntense;
			if (!info->releasesSubtreeMemory)
				parentGroupNode->maxNumConcRetainedMemIntenseOps += childMemIntense;
		}

		/* Reset the groupNode to point to its parentGroupNode */
		context->groupNode = GetParentOperatorGroup(context->groupNode);
	}

	return result;
}

/*
 * PolicyEagerFreePrelimBranches
 *    Same as PolicyAutoPrelimBranches(), for the eager free policy.
 *
 * Apply the same rule both to the Append's group (including child-group roots)
 * and to its child-group footprints.  Otherwise the latter still divide the
 * budget among mutually exclusive branches and cap their quotas too low.
 *
 * Visit the branches in the same order as plan_tree_walker(), so the groups
 * get the same numbers when the memory is assigned later.
 */
static bool
PolicyEagerFreePrelimBranches(Append *append, PolicyEagerFreeContext *context)
{
	OperatorGroupNode *groupNode = context->groupNode;
	uint64		baseMemIntense;
	uint64		baseRetainedMemIntense;
	uint64		baseNonMemIntense;
	uint64		baseChildMemIntense;
	uint64		baseRetainedChildMemIntense;
	uint64		baseChildNonMemIntense;
	uint64		retainedMemIntense = 0;
	uint64		maxReleasedMemIntense = 0;
	uint64		retainedChildMemIntense = 0;
	uint64		maxReleasedChildMemIntense = 0;
	uint64		maxNonMemIntense = 0;
	uint64		maxChildNonMemIntense = 0;
	ListCell   *lc;

	Assert(groupNode != NULL);

	if (walk_plan_node_fields((Plan *) append, PolicyEagerFreePrelimWalker_adapter, context))
		return true;

	baseMemIntense = groupNode->numMemIntenseOps;
	baseRetainedMemIntense = groupNode->numRetainedMemIntenseOps;
	baseNonMemIntense = groupNode->numNonMemIntenseOps;
	baseChildMemIntense = groupNode->maxNumConcMemIntenseOps;
	baseRetainedChildMemIntense = groupNode->maxNumConcRetainedMemIntenseOps;
	baseChildNonMemIntense = groupNode->maxNumConcNonMemIntenseOps;

	foreach(lc, append->appendplans)
	{
		Node	   *branch = lfirst(lc);
		uint64		branchMemIntense;
		uint64		branchRetainedMemIntense;
		uint64		branchChildMemIntense;
		uint64		branchRetainedChildMemIntense;

		groupNode->numMemIntenseOps = baseMemIntense;
		groupNode->numRetainedMemIntenseOps = baseRetainedMemIntense;
		groupNode->numNonMemIntenseOps = baseNonMemIntense;
		groupNode->maxNumConcMemIntenseOps = baseChildMemIntense;
		groupNode->maxNumConcRetainedMemIntenseOps = baseRetainedChildMemIntense;
		groupNode->maxNumConcNonMemIntenseOps = baseChildNonMemIntense;

		if (PolicyEagerFreePrelimWalker(branch, context))
			return true;

		branchMemIntense = groupNode->numMemIntenseOps - baseMemIntense;
		branchRetainedMemIntense = groupNode->numRetainedMemIntenseOps - baseRetainedMemIntense;
		branchChildMemIntense = groupNode->maxNumConcMemIntenseOps - baseChildMemIntense;
		branchRetainedChildMemIntense = groupNode->maxNumConcRetainedMemIntenseOps - baseRetainedChildMemIntense;
		Assert(branchRetainedMemIntense <= branchMemIntense);
		Assert(branchRetainedChildMemIntense <= branchChildMemIntense);
		retainedMemIntense += branchRetainedMemIntense;
		retainedChildMemIntense += branchRetainedChildMemIntense;
		maxReleasedMemIntense = Max(maxReleasedMemIntense,
									branchMemIntense - branchRetainedMemIntense);
		maxReleasedChildMemIntense = Max(maxReleasedChildMemIntense,
										 branchChildMemIntense - branchRetainedChildMemIntense);
		maxNonMemIntense = Max(maxNonMemIntense,
							   groupNode->numNonMemIntenseOps - baseNonMemIntense);
		maxChildNonMemIntense = Max(maxChildNonMemIntense,
									groupNode->maxNumConcNonMemIntenseOps - baseChildNonMemIntense);
	}

	groupNode->numMemIntenseOps = baseMemIntense + retainedMemIntense + maxReleasedMemIntense;
	groupNode->numRetainedMemIntenseOps = baseRetainedMemIntense + retainedMemIntense;
	groupNode->numNonMemIntenseOps = baseNonMemIntense + maxNonMemIntense;
	groupNode->maxNumConcMemIntenseOps = baseChildMemIntense + retainedChildMemIntense + maxReleasedChildMemIntense;
	groupNode->maxNumConcRetainedMemIntenseOps = baseRetainedChildMemIntense + retainedChildMemIntense;
	groupNode->maxNumConcNonMemIntenseOps = baseChildNonMemIntense + maxChildNonMemIntense;

	return false;
}

/*
 * PolicyEagerFreeAssignWalker
 *    Walk the plan tree and assign the memory to each plan node.
 */
static bool
PolicyEagerFreeAssignWalker(Node *node, PolicyEagerFreeContext *context)
{
	if (node == NULL)
	{
		return false;
	}

	Assert(context);

	const uint64 nonMemIntenseOpMemKB = (uint64)(*gp_resmanager_memory_policy_auto_fixed_mem);

	if (is_plan_node(node))
	{
		Plan *planNode = (Plan *)node;

		context->groupNode = FindOperatorGroupForOperator(node, context);
		Assert(context->groupNode != NULL);

		/*
		 * If this is the root node in a group, compute the new query limit for
		 * all child groups of the parent group.
		 */
		if (IsRootOperatorInGroup(node, context->operatorMemory) &&
			GetParentOperatorGroup(context->groupNode) != NULL)
		{
			ComputeMemLimitForChildGroups(GetParentOperatorGroup(context->groupNode));
		}

		if (!GetOperatorMemoryInfo(node, context->operatorMemory)->memoryIntensive)
		{
			planNode->operatorMemKB = nonMemIntenseOpMemKB;
		}
		else
		{
			/*
			 * Evenly distribute the remaining memory among all memory-intensive
			 * operators.
			 */
			uint64 memKB = ComputeAvgMemKBForMemIntenseOp(context->groupNode);

			planNode->operatorMemKB = memKB;

			OperatorGroupNode *parentGroupNode = GetParentOperatorGroup(context->groupNode);

			/*
			 * If this is the root node in the group, we also calculate the memory
			 * for this node as it appears in the parent group. The final memory limit
			 * for this node is the minimal value of the two.
			 */
			if (IsRootOperatorInGroup(node, context->operatorMemory) &&
				parentGroupNode != NULL)
			{
				uint64 memKBInParentGroup = ComputeAvgMemKBForMemIntenseOp(parentGroupNode);

				if (memKBInParentGroup < planNode->operatorMemKB)
				{
					planNode->operatorMemKB = memKBInParentGroup;
				}
			}
		}
	}

	bool result = plan_tree_walker(node, PolicyEagerFreeAssignWalker_adapter, context, true);
	Assert(!result);

	/*
	 * If this node is the root in a group, we reset some values in the context.
	 */
	if (IsRootOperatorInGroup(node, context->operatorMemory))
	{
		Assert(context->groupNode != NULL);
		context->groupNode = GetParentOperatorGroup(context->groupNode);
	}

	return result;
}

static bool
PolicyAutoPrelimWalker_adapter(Node *node, void *context)
{
	return PolicyAutoPrelimWalker(node, (PolicyAutoContext *) context);
}

static bool
PolicyAutoAssignWalker_adapter(Node *node, void *context)
{
	return PolicyAutoAssignWalker(node, (PolicyAutoContext *) context);
}

static bool
PolicyEagerFreePrelimWalker_adapter(Node *node, void *context)
{
	return PolicyEagerFreePrelimWalker(node, (PolicyEagerFreeContext *) context);
}

static bool
PolicyEagerFreeAssignWalker_adapter(Node *node, void *context)
{
	return PolicyEagerFreeAssignWalker(node, (PolicyEagerFreeContext *) context);
}

/*
 * PolicyEagerFreeAssignOperatorMemoryKB
 *    Main entry point for memory quota OPTIMIZE. This function distributes the memory
 * among all operators in a more optimized way than the AUTO policy.
 *
 * This function considers not all memory-intensive operators will be active concurrently,
 * and distributes the memory accordingly.
 */
void
PolicyEagerFreeAssignOperatorMemoryKB(PlannedStmt *stmt, uint64 memAvailableBytes, int eflags)
{
	PolicyEagerFreeContext ctx;
	exec_init_plan_tree_base(&ctx.base, stmt);
	ctx.groupTree = NULL;
	ctx.groupNode = NULL;
	ctx.nextGroupId = 0;
	ctx.queryMemKB = memAvailableBytes / 1024;
	ctx.operatorMemory = BuildOperatorMemoryInfo(stmt, eflags);

#ifdef USE_ASSERT_CHECKING
	bool result =
#endif
		PolicyEagerFreePrelimWalker((Node *) stmt->planTree, &ctx);

	Assert(!result);

	/*
	 * Reset groupNode and nextGroupId so that we can start from the
	 * beginning of the group tree.
	 */
	ctx.groupNode = NULL;
	ctx.nextGroupId = 0;

	/*
	 * Check if memory exceeds the limit in the root group
	 */
	const uint64 nonMemIntenseOpMemKB = (uint64)(*gp_resmanager_memory_policy_auto_fixed_mem);
	if (ctx.groupTree->groupMemKB < ctx.groupTree->numNonMemIntenseOps * nonMemIntenseOpMemKB)
	{
		ereport(ERROR,
			(errcode(ERRCODE_INSUFFICIENT_RESOURCES),
			errmsg("insufficient memory reserved for statement")));
	}

#ifdef USE_ASSERT_CHECKING
	result =
#endif
		PolicyEagerFreeAssignWalker((Node *) stmt->planTree, &ctx);

	Assert(!result);
	hash_destroy(ctx.operatorMemory);
}

/*
 * Calculate the amount of memory reserved for the query
 */
int64
ResourceManagerGetQueryMemoryLimit(PlannedStmt* stmt)
{
	if (Gp_role != GP_ROLE_DISPATCH && !IS_SINGLENODE())
		return stmt->query_mem;

	/* no limits in single user mode. */
	if (!IsUnderPostmaster)
		return 0;

	Assert(gp_session_id > -1);
	Assert(ActivePortal != NULL);

	if (IsResQueueEnabled())
		return ResourceQueueGetQueryMemoryLimit(stmt, ActivePortal->queueId);
	else if (IsResGroupEnabled())
		return ResourceGroupGetQueryMemoryLimit();

	/* RG FIXME: should we return statement_mem every time? */
	return (uint64) statement_mem * 1024L;
}
