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
#include "cdb/cdbvars.h"
#include "optimizer/walkers.h"
#include "utils/guc.h"
#include "utils/memutils.h"

bool		catalogless_planning_write = false;

PlannedStmt *
CataloglessPlanner(Query *query, const char *text, int options,
				   ParamListInfo params, OptimizerOptions *optimizerOptions)
{
	planner_hook_type next_planner = catalogless_prev_planner ?
		catalogless_prev_planner : standard_planner;
	PlannedStmt *result;
	bool		saved_optimizer = optimizer;
	bool		saved_direct_dispatch = gp_enable_direct_dispatch;

	if (!catalogless_planning_write &&
		!(TempResultHasEntries() && CataloglessHasQuery(query)))
		return next_planner(query, text, options, params, optimizerOptions);

	/*
	 * Only the PostgreSQL planner invokes the path hook that turns the
	 * marker into a CataloglessRead with the result's distribution policy.
	 * CTAS also needs a writer on each participating segment. Disable
	 * direct dispatch before other hooks size their runtime filters.
	 */
	if (optimizer && optimizer_trace_fallback)
		ereport(INFO,
				(errmsg("falling back to the PostgreSQL planner for a catalogless temporary table")));

	PG_TRY();
	{
		optimizer = false;
		gp_enable_direct_dispatch = false;
		result = next_planner(query, text, options, params, optimizerOptions);
	}
	PG_FINALLY();
	{
		optimizer = saved_optimizer;
		gp_enable_direct_dispatch = saved_direct_dispatch;
	}
	PG_END_TRY();
	return result;
}

typedef struct ReaderContext
{
	plan_tree_base_prefix base;
	MemoryContext volatile pins;	/* allocated lazily, released on startup error */
} ReaderContext;

static bool
pin_readers(Node *node, void *arg)
{
	ReaderContext *context = arg;

	if (!node)
		return false;
	if (IsA(node, CustomScan))
	{
		CustomScan *scan = (CustomScan *) node;

		if (strcmp(scan->methods->CustomName, CATALOGLESS_READ_NODE) == 0)
		{
			List	   *data = scan->custom_private;

			if (!context->pins)
				context->pins = AllocSetContextCreate(CurrentMemoryContext,
													  "Catalogless reader pins",
													  ALLOCSET_SMALL_SIZES);
			TempResultAcquireRef(strVal(linitial(data)), intVal(lsecond(data)), context->pins);
		}
	}
	return plan_tree_walker(node, pin_readers, context, false);
}

void
CataloglessExecutorStart(QueryDesc *desc, int eflags)
{
	ExecutorStart_hook_type next_start = catalogless_prev_start ?
		catalogless_prev_start : standard_ExecutorStart;
	PlannedStmt *stmt = desc->plannedstmt;
	ReaderContext context = {0};
	ListCell   *lc;

	if (Gp_role == GP_ROLE_EXECUTE || !TempResultHasEntries())
	{
		next_start(desc, eflags);
		return;
	}

	/*
	 * A published result is immutable. Pin readers in the main plan and
	 * subplans before dispatch without changing the cached plan.
	 */
	exec_init_plan_tree_base(&context.base, stmt);
	PG_TRY();
	{
		pin_readers((Node *) stmt->planTree, &context);
		foreach(lc, stmt->subplans)
			pin_readers(lfirst(lc), &context);
		next_start(desc, eflags);
		if (context.pins)
			MemoryContextSetParent(context.pins, desc->estate->es_query_cxt);
	}
	PG_CATCH();
	{
		if (context.pins)
			MemoryContextDelete(context.pins);
		PG_RE_THROW();
	}
	PG_END_TRY();
}
