/*--------------------------------------------------------------------------
 *
 * test_planner.c
 *		Test correctness of optimizer's predicate proof logic.
 *
 * Copyright (c) 2018, PostgreSQL Global Development Group
 *
 * IDENTIFICATION
 *		src/test/modules/test_planner/test_planner.c
 *
 * -------------------------------------------------------------------------
 */

#include "postgres.h"
#include "funcapi.h"
#include "optimizer/optimizer.h"
#include "utils/builtins.h"

#include "integration_tests/planner_integration_tests.h"
#include "src/planner_test_helpers.h"

PG_MODULE_MAGIC;
extern Datum test_planner(PG_FUNCTION_ARGS);
extern Datum get_plan_targetlist_origins(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(test_planner);
PG_FUNCTION_INFO_V1(get_plan_targetlist_origins);

Datum
test_planner(PG_FUNCTION_ARGS)
{
	run_planner_integration_test_suite();


	PG_RETURN_VOID();
}

Datum
get_plan_targetlist_origins(PG_FUNCTION_ARGS)
{
	char	   *query_string = text_to_cstring(PG_GETARG_TEXT_PP(0));
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	Query	   *query;
	PlannedStmt *plannedstmt;
	const char *plan_gen;
	ListCell   *lc;

	InitMaterializedSRF(fcinfo, 0);

	query = make_query(query_string);
	plannedstmt = planner(query, query_string, 0, NULL);
	plan_gen = (plannedstmt->planGen == PLANGEN_OPTIMIZER)
		? "optimizer" : "planner";

	foreach(lc, plannedstmt->planTree->targetlist)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		Datum		values[5];
		bool		nulls[5];

		if (tle->resjunk)
			continue;

		memset(values, 0, sizeof(values));
		memset(nulls, 0, sizeof(nulls));

		values[0] = Int16GetDatum(tle->resno);
		if (tle->resname != NULL)
			values[1] = CStringGetTextDatum(tle->resname);
		else
			nulls[1] = true;
		values[2] = ObjectIdGetDatum(tle->resorigtbl);
		values[3] = Int16GetDatum(tle->resorigcol);
		values[4] = CStringGetTextDatum(plan_gen);

		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}

	return (Datum) 0;
}
