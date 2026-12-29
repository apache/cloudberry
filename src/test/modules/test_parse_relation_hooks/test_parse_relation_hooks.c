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

/* Two read-only providers share a name. */
#include "postgres.h"

#include "access/tupdesc.h"
#include "catalog/pg_type_d.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "parser/analyze.h"
#include "parser/parse_relation.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/plancache.h"
#include "utils/queryenvironment.h"

PG_MODULE_MAGIC;
void		_PG_init(void);
PG_FUNCTION_INFO_V1(test_set_provider);
PG_FUNCTION_INFO_V1(test_parse_enr);

static ParseRelationHooks reader;

static bool
resolve_alias(const RangeVar *rv, Node **replacement, char *name)
{
	RangeVar   *rel = makeRangeVar("public", name, rv->location);

	rel->alias = rv->alias ? copyObject(rv->alias) : makeAlias(pstrdup(rv->relname), NIL);
	*replacement = (Node *) rel;
	return true;
}

static bool
resolve_read(ParseState *pstate, const RangeVar *rv, Node **replacement)
{
	if (!rv->schemaname && strcmp(rv->relname, "pr_unregister") == 0)
		unregister_parse_relation_hooks(&reader);
	if (rv->schemaname || strcmp(rv->relname, "pr_shared") != 0)
		return false;
	return resolve_alias(rv, replacement, "pr_read");
}

static bool
resolve_other(ParseState *pstate, const RangeVar *rv, Node **replacement)
{
	if (rv->schemaname)
		return false;
	if (strcmp(rv->relname, "pr_probe") == 0)
		elog(ERROR, "provider called for a catalog-only reference");
	if (strcmp(rv->relname, "pr_shared") && strcmp(rv->relname, "pr_alternate"))
		return false;
	return resolve_alias(rv, replacement, "pr_other");
}

static ParseRelationHooks reader = {
	.resolveFrom = resolve_read
};

static ParseRelationHooks other = {
	.resolveFrom = resolve_other
};

void
_PG_init(void)
{
	register_parse_relation_hooks(&reader);
	if (!process_shared_preload_libraries_in_progress)
		ResetPlanCache();
}

Datum
test_set_provider(PG_FUNCTION_ARGS)
{
	ParseRelationHooks *hooks = PG_GETARG_BOOL(0) ? &other : &reader;

	if (PG_GETARG_BOOL(1))
		register_parse_relation_hooks(hooks);
	else
		unregister_parse_relation_hooks(hooks);
	ResetPlanCache();
	PG_RETURN_VOID();
}

/* Exercise the analyzer with a query-local ENR, without planning a scan. */
Datum
test_parse_enr(PG_FUNCTION_ARGS)
{
	char	   *sql = text_to_cstring(PG_GETARG_TEXT_PP(0));
	QueryEnvironment *env = create_queryEnv();
	EphemeralNamedRelationData enr = {0};
	List	   *statements;
	Query	   *query;

	enr.md.name = "pr_shared";
	enr.md.enrtype = ENR_NAMED_TUPLESTORE;
	enr.md.tupdesc = CreateTemplateTupleDesc(1);
	TupleDescInitEntry(enr.md.tupdesc, 1, "i", INT4OID, -1, 0);
	register_ENR(env, &enr);
	statements = pg_parse_query(sql);
	if (list_length(statements) != 1)
		elog(ERROR, "expected one test statement");
	query = parse_analyze_fixedparams(linitial_node(RawStmt, statements),
									  sql, NULL, 0, env);
	PG_RETURN_BOOL(query->rtable != NIL &&
				   linitial_node(RangeTblEntry, query->rtable)->rtekind == RTE_NAMEDTUPLESTORE);
}
