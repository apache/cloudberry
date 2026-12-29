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
#include "access/xact.h"
#include "catalog/heap.h"
#include "catalog/namespace.h"
#include "catalog/pg_class.h"
#include "cdb/cdbdisp_query.h"
#include "cdb/cdbllize.h"
#include "cdb/cdbvars.h"
#include "cdb/memquota.h"
#include "commands/createas.h"
#include "commands/defrem.h"
#include "executor/executor.h"
#include "utils/lsyscache.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "optimizer/walkers.h"
#include "rewrite/rewriteHandler.h"
#include "tcop/pquery.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/resgroup.h"
#include "utils/snapmgr.h"

static bool
catalogless_option(CreateTableAsStmt *stmt)
{
	IntoClause *into = stmt->into;
	List	   *options = NIL;
	DefElem    *found = NULL;
	ListCell   *lc;

	foreach(lc, into->options)
	{
		DefElem    *def = (DefElem *) lfirst(lc);

		if (IsA(def, DefElem) &&
			def->defnamespace == NULL &&
			pg_strcasecmp(def->defname, "catalogless") == 0)
		{
			if (found != NULL)
				ereport(ERROR,
						(errcode(ERRCODE_SYNTAX_ERROR),
						 errmsg("conflicting or redundant options")));
			found = def;
		}
		else
			options = lappend(options, def);
	}

	if (found == NULL)
		return false;

	into->options = options;
	if (!defGetBoolean(found))
		return false;

	if (into->options != NIL)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("unrecognized parameter \"%s\" for catalogless temp table",
						((DefElem *) linitial(into->options))->defname)));
	if (into->accessMethod != NULL || into->tableSpaceName != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("catalogless temp tables do not support USING or TABLESPACE")));
	if (stmt->objtype == OBJECT_MATVIEW)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("catalogless is not supported for materialized views")));
	if (into->rel->relpersistence != RELPERSISTENCE_TEMP)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("catalogless requires TEMP"),
				 errhint("Use CREATE TEMP TABLE ... WITH (catalogless) AS ...")));
	/* Normalize the private CTAS copy before checking for collisions. */
	if (into->rel->schemaname == NULL)
		into->rel->schemaname = pstrdup(CATALOGLESS_SCHEMA);
	else if (strcmp(into->rel->schemaname, CATALOGLESS_SCHEMA) != 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_TABLE_DEFINITION),
				 errmsg("catalogless temp tables require schema \"%s\"", CATALOGLESS_SCHEMA)));
	if (into->skipData)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("catalogless temp tables: WITH NO DATA is not supported")));
	if (IsA(stmt->query, ExecuteStmt))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("catalogless temp tables: CREATE TABLE AS EXECUTE is not supported")));
	return true;
}


typedef struct NodeIdContext
{
	plan_tree_base_prefix base;
	int			maxid;
} NodeIdContext;

static bool
max_node_id(Node *node, void *arg)
{
	NodeIdContext *context = arg;

	if (!node)
		return false;
	if (is_plan_node(node))
		context->maxid = Max(context->maxid, ((Plan *) node)->plan_node_id);
	return plan_tree_walker(node, max_node_id, arg, false);
}

static void
run_ctas(CreateTableAsStmt *ctas, const char *text, ParamListInfo params,
		 QueryEnvironment *queryEnv, QueryCompletion *qc)
{
	IntoClause *into = ctas->into;
	Query	   *query;
	int32		vid;
	List	   *rewritten;
	PlannedStmt *plan;
	QueryDesc  *desc;
	TupleDesc	storedesc;
	TempResultEntry *entry;
	GpPolicy   *policy;
	ListCell   *lc;
	int			i;
	NodeIdContext nodeids = {0};
	uint64		count;
	bool		saved_write = catalogless_planning_write;

	PreventCommandIfParallelMode("CREATE TABLE AS");
	vid = TempResultAssignId();
	query = copyObject(castNode(Query, ctas->query));
	rewritten = QueryRewrite(query);
	if (list_length(rewritten) != 1)
		elog(ERROR, "unexpected catalogless source rewrite result");
	query = linitial_node(Query, rewritten);
	query->parentStmtType = PARENTSTMTTYPE_CTAS;
	PG_TRY();
	{
		catalogless_planning_write = true;
		plan = pg_plan_query(query, text, 0, params);
	}
	PG_FINALLY();
	{
		catalogless_planning_write = saved_write;
	}
	PG_END_TRY();
	storedesc = ExecCleanTypeFromTL(plan->planTree->targetlist);
	lc = list_head(into->colNames);
	for (i = 0; i < storedesc->natts && lc; i++, lc = lnext(into->colNames, lc))
		namestrcpy(&TupleDescAttr(storedesc, i)->attname, strVal(lfirst(lc)));
	if (lc)
		ereport(ERROR, (errcode(ERRCODE_SYNTAX_ERROR), errmsg("too many column names were specified")));
	CheckAttributeNamesTypes(storedesc, RELKIND_RELATION, 0);
	policy = plan->intoPolicy;
	if (Gp_role == GP_ROLE_UTILITY && !policy)
		policy = makeGpPolicy(POLICYTYPE_ENTRY, 0, -1);
	entry = TempResultRegister(into->rel->relname, vid, storedesc, policy, into->onCommit);
	exec_init_plan_tree_base(&nodeids.base, plan);
	max_node_id((Node *) plan->planTree, &nodeids);
	foreach(lc, plan->subplans)
		max_node_id(lfirst(lc), &nodeids);
	plan->planTree = (Plan *) CataloglessMakeWriter(plan->planTree, entry);
	plan->planTree->plan_node_id = nodeids.maxid + 1;
	/* The source already has a writer slice and the required distribution. */
	plan->intoClause = NULL;
	plan->intoPolicy = NULL;
	PushCopiedSnapshot(GetActiveSnapshot());
	UpdateActiveSnapshotCommandId();
	desc = CreateQueryDesc(plan, text, GetActiveSnapshot(), InvalidSnapshot,
						   None_Receiver, params, queryEnv, 0);
	check_and_unassign_from_resgroup(plan);
	plan->query_mem = ResourceManagerGetQueryMemoryLimit(plan);
	ExecutorStart(desc, 0);
	ExecutorRun(desc, ForwardScanDirection, 0, true);
	ExecutorFinish(desc);
	ExecutorEnd(desc);
	count = desc->es_processed;
	if (GpPolicyIsReplicated(policy))
		count /= policy->numsegments;
	if (Gp_role == GP_ROLE_DISPATCH)
		TempResultPublish(entry, count);
	if (qc)
		SetQueryCompletion(qc, CMDTAG_SELECT, count);
	FreeQueryDesc(desc);
	PopActiveSnapshot();
	FreeTupleDesc(storedesc);
}

/*
 * CdbDispatchCommand sends SQL text to the writer, which starts a local
 * portal without a QueryDispatchDesc.  A user SELECT or INSERT can also run
 * on a writer QE, but its dispatched plan must never mutate the registry.
 */
static void
check_writer_command(const char *name)
{
	if (Gp_role != GP_ROLE_EXECUTE || !Gp_is_writer ||
		ActivePortal == NULL || ActivePortal->ddesc != NULL)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("%s is restricted to dispatched writer commands", name)));
}

PG_FUNCTION_INFO_V1(catalogless_drop_internal);
Datum
catalogless_drop_internal(PG_FUNCTION_ARGS)
{
	check_writer_command("catalogless_drop_internal");
	TempResultRemove(text_to_cstring(PG_GETARG_TEXT_PP(0)), PG_GETARG_INT32(1));
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(catalogless_discard_internal);
Datum
catalogless_discard_internal(PG_FUNCTION_ARGS)
{
	check_writer_command("catalogless_discard_internal");
	TempResultDiscard();
	PG_RETURN_VOID();
}

static void
call_utility(PlannedStmt *stmt, const char *text, bool readOnly,
			 ProcessUtilityContext context, ParamListInfo params,
			 QueryEnvironment *env, DestReceiver *dest, QueryCompletion *qc)
{
	if (catalogless_prev_utility)
		catalogless_prev_utility(stmt, text, readOnly, context, params, env, dest, qc);
	else
		standard_ProcessUtility(stmt, text, readOnly, context, params, env, dest, qc);
}

/* Only DROP TABLE is supported for a catalogless utility target. */
static void
check_target(RangeVar *rv)
{
	if (rv && TempResultResolve(rv, false))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("\"%s\" is a catalogless temp table", rv->relname),
						errdetail("Catalogless temp tables support SELECT and DROP TABLE.")));
}

/*
 * CREATE chooses a namespace from the destination. RENAME and CREATE
 * INDEX inherit the existing relation's namespace. For both, reject a
 * collision before core can create a real relation in the extension schema.
 */
static void
check_new_name(RangeVar *rv, const char *newname)
{
	const char *name = newname ? newname : rv->relname;
	Oid			nsp;

	/* An ordinary temporary relation lives in a separate namespace. */
	if (rv->relpersistence == RELPERSISTENCE_TEMP && rv->schemaname == NULL)
		return;
	if (!TempResultLookup(name))
		return;
	if (newname)
	{
		Oid			oid = RangeVarGetRelid(rv, NoLock, true);

		if (!OidIsValid(oid))
			return;
		nsp = get_rel_namespace(oid);
	}
	else
		nsp = RangeVarGetCreationNamespace(rv);
	if (OidIsValid(nsp) && nsp == get_namespace_oid(CATALOGLESS_SCHEMA, true))
		ereport(ERROR, (errcode(ERRCODE_DUPLICATE_TABLE),
						errmsg("relation \"%s\" already exists", name),
						errdetail("\"%s\" is a catalogless temp table.", name)));
}

static void
check_ctas(CreateTableAsStmt *ctas, bool catalogless)
{
	if (catalogless)
	{
		TempResultCheckCanCreate();
		if (ctas->into->onCommit == ONCOMMIT_DELETE_ROWS)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("ON COMMIT DELETE ROWS is not supported for catalogless temp tables"),
							errhint("Use ON COMMIT DROP to release the result at commit.")));
		if (ctas->if_not_exists)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("IF NOT EXISTS is not supported for catalogless temp tables")));
		/* Check the extension schema without initializing pg_temp. */
		CreateTableAsRelExists(ctas);
	}
	check_new_name(ctas->into->rel, NULL);
}

/* Some utility commands carry lists of names instead of RangeVars. */
static void
check_object(ObjectType type, Node *object)
{
	List	   *names;

	if (!object || !IsA(object, List))
		return;
	names = (List *) object;
	switch (type)
	{
		case OBJECT_COLUMN:
		case OBJECT_TRIGGER:
		case OBJECT_RULE:
		case OBJECT_POLICY:
		case OBJECT_TABCONSTRAINT:
			if (list_length(names) < 2)
				return;
			names = list_copy_head(names, list_length(names) - 1);
			break;
		case OBJECT_TABLE:
		case OBJECT_VIEW:
		case OBJECT_MATVIEW:
		case OBJECT_FOREIGN_TABLE:
		case OBJECT_SEQUENCE:
		case OBJECT_INDEX:
			break;
		default:
			return;
	}
	check_target(makeRangeVarFromNameList(names));
}

static void
check_table_element(Node *element)
{
	ListCell   *lc;

	if (!element)
		return;
	if (IsA(element, TableLikeClause))
		check_target(((TableLikeClause *) element)->relation);
	else if (IsA(element, Constraint))
		check_target(((Constraint *) element)->pktable);
	else if (IsA(element, ColumnDef))
	{
		foreach(lc, ((ColumnDef *) element)->constraints)
			check_table_element(lfirst(lc));
	}
	else if (IsA(element, PartitionCmd))
		check_target(((PartitionCmd *) element)->name);
	else if (IsA(element, RangeVar))
		check_target((RangeVar *) element);
}

static void
check_utility_targets(Node *node)
{
	List	   *targets = NIL;
	ListCell   *lc;

	switch (nodeTag(node))
	{
		case T_CreateStmt:
		case T_CreateForeignTableStmt:
			check_new_name(((CreateStmt *) node)->relation, NULL);
			foreach(lc, ((CreateStmt *) node)->tableElts)
				check_table_element(lfirst(lc));
			targets = ((CreateStmt *) node)->inhRelations;
			break;
		case T_ViewStmt:
			check_new_name(((ViewStmt *) node)->view, NULL);
			break;
		case T_CreateSeqStmt:
			check_new_name(((CreateSeqStmt *) node)->sequence, NULL);
			break;
		case T_RenameStmt:
			{
				RenameStmt *rename = (RenameStmt *) node;
				RangeVar   *rv = rename->relation;

				check_target(rv);
				if (rv && !rename->subname)
					check_new_name(rv, rename->newname);
				break;
			}
		case T_TruncateStmt:
			targets = ((TruncateStmt *) node)->relations;
			break;
		case T_LockStmt:
			targets = ((LockStmt *) node)->relations;
			break;
		case T_GrantStmt:
			if (((GrantStmt *) node)->targtype == ACL_TARGET_OBJECT)
				targets = ((GrantStmt *) node)->objects;
			break;
		case T_VacuumStmt:
			foreach(lc, ((VacuumStmt *) node)->rels)
				check_target(lfirst_node(VacuumRelation, lc)->relation);
			break;
		case T_DropStmt:
			{
				DropStmt   *drop = (DropStmt *) node;

				foreach(lc, drop->objects)
					check_object(drop->removeType, lfirst(lc));
				break;
			}
		case T_CommentStmt:
			check_object(((CommentStmt *) node)->objtype, ((CommentStmt *) node)->object);
			break;
		case T_SecLabelStmt:
			check_object(((SecLabelStmt *) node)->objtype, ((SecLabelStmt *) node)->object);
			break;
		case T_CreateStatsStmt:
			targets = ((CreateStatsStmt *) node)->relations;
			break;
		case T_AlterObjectDependsStmt:
			check_target(((AlterObjectDependsStmt *) node)->relation);
			break;
		case T_AlterTableStmt:
			check_target(((AlterTableStmt *) node)->relation);
			foreach(lc, ((AlterTableStmt *) node)->cmds)
				check_table_element(lfirst_node(AlterTableCmd, lc)->def);
			break;
		case T_IndexStmt:
			{
				IndexStmt  *index = (IndexStmt *) node;

				check_target(index->relation);
				if (index->idxname)
					check_new_name(index->relation, index->idxname);
				break;
			}
		case T_CopyStmt:
			check_target(((CopyStmt *) node)->relation);
			break;
		case T_CreatePolicyStmt:
			check_target(((CreatePolicyStmt *) node)->table);
			break;
		case T_AlterPolicyStmt:
			check_target(((AlterPolicyStmt *) node)->table);
			break;
		case T_CreateTrigStmt:
			check_target(((CreateTrigStmt *) node)->relation);
			break;
		case T_RuleStmt:
			check_target(((RuleStmt *) node)->relation);
			break;
		case T_ClusterStmt:
			check_target(((ClusterStmt *) node)->relation);
			break;
		case T_ReindexStmt:
			check_target(((ReindexStmt *) node)->relation);
			break;
		case T_AlterObjectSchemaStmt:
			{
				AlterObjectSchemaStmt *alter = (AlterObjectSchemaStmt *) node;

				check_target(alter->relation);
				if (alter->relation && strcmp(alter->newschema, CATALOGLESS_SCHEMA) == 0)
					check_new_name(makeRangeVar(alter->newschema, alter->relation->relname, -1), NULL);
				break;
			}
		case T_AlterOwnerStmt:
			check_target(((AlterOwnerStmt *) node)->relation);
			break;
		case T_RefreshMatViewStmt:
			check_target(((RefreshMatViewStmt *) node)->relation);
			break;
		default:
			break;
	}
	foreach(lc, targets)
		if (IsA(lfirst(lc), RangeVar))
		check_target(lfirst_node(RangeVar, lc));
}

/* DO and CALL execute transient SPI commands, not stored query trees. */
static bool
allows_queries(Node *node)
{
	return IsA(node, PrepareStmt) || IsA(node, ExecuteStmt) ||
		IsA(node, ExplainStmt) || IsA(node, DeclareCursorStmt) ||
		IsA(node, DoStmt) || IsA(node, CallStmt) ||
		(IsA(node, CopyStmt) && ((CopyStmt *) node)->query != NULL &&
		 !((CopyStmt *) node)->is_from) ||
		(IsA(node, CreateTableAsStmt) && ((CreateTableAsStmt *) node)->objtype == OBJECT_TABLE);
}

void
CataloglessProcessUtility(PlannedStmt *stmt, const char *text, bool readOnly,
						  ProcessUtilityContext context, ParamListInfo params,
						  QueryEnvironment *env, DestReceiver *dest, QueryCompletion *qc)
{
	Node	   *node = stmt->utilityStmt;
	bool		deny = catalogless_deny_references;
	bool		saved_write = catalogless_planning_write;
	bool		explain_write = false;

	if (IsA(node, DiscardStmt))
	{
		DiscardMode target = ((DiscardStmt *) node)->target;

		/*
		 * Reject busy results before core touches the temp namespace or
		 * dispatches DISCARD TEMP.  Our drops roll back with the command.
		 */
		if (target == DISCARD_TEMP)
			TempResultDiscard();

		call_utility(stmt, text, readOnly, context, params, env, dest, qc);

		/*
		 * DISCARD ALL closes portals first and deliberately leaves ordinary
		 * QE temp namespaces alone.  Only discard our writer state there.
		 */
		if (target == DISCARD_ALL && TempResultHasEntries())
		{
			TempResultDiscard();
			if (Gp_role == GP_ROLE_DISPATCH)
				CdbDispatchCommand("SELECT " CATALOGLESS_SCHEMA ".catalogless_discard_internal()",
								   DF_CANCEL_ON_ERROR | DF_NEED_TWO_PHASE | DF_WITH_SNAPSHOT, NULL);
		}
		return;
	}

	if (Gp_role != GP_ROLE_EXECUTE && IsA(node, CreateTableAsStmt))
	{
		CreateTableAsStmt *ctas = (CreateTableAsStmt *) copyObject(node);
		bool		catalogless = catalogless_option(ctas);

		check_ctas(ctas, catalogless);
		if (catalogless)
		{
			run_ctas(ctas, text, params, env, qc);
			return;
		}
		/* catalogless=false is an ordinary CTAS; strip only that option. */
		stmt = copyObject(stmt);
		stmt->utilityStmt = (Node *) ctas;
		node = (Node *) ctas;
		readOnly = false;
	}
	if (Gp_role != GP_ROLE_EXECUTE && TempResultHasEntries() &&
		!(IsA(node, DropStmt) && ((DropStmt *) node)->removeType == OBJECT_TABLE))
		check_utility_targets(node);
	if (Gp_role != GP_ROLE_EXECUTE && IsA(node, DropStmt) &&
		((DropStmt *) node)->removeType == OBJECT_TABLE && TempResultHasEntries())
	{
		DropStmt   *drop = (DropStmt *) copyObject(node);
		List	   *ids = TempResultResolveDrop(drop);
		List	   *remaining = NIL;
		StringInfoData command;

		ListCell   *lc,
				   *id;

		initStringInfo(&command);
		forboth(lc, drop->objects, id, ids)
		{
			RangeVar   *rv = makeRangeVarFromNameList(lfirst(lc));
			int32		vid = lfirst_int(id);

			if (!vid)
				remaining = lappend(remaining, lfirst(lc));
			else
			{
				appendStringInfo(&command, "%s " CATALOGLESS_SCHEMA ".catalogless_drop_internal(%s, %d)",
								 command.len ? "," : "SELECT", quote_literal_cstr(rv->relname), vid);
			}
		}
		if (command.len && Gp_role == GP_ROLE_DISPATCH)
			CdbDispatchCommand(command.data, DF_CANCEL_ON_ERROR | DF_NEED_TWO_PHASE | DF_WITH_SNAPSHOT, NULL);
		forboth(lc, drop->objects, id, ids)
			if (lfirst_int(id))
			TempResultRemove(makeRangeVarFromNameList(lfirst(lc))->relname, lfirst_int(id));
		pfree(command.data);
		if (remaining == NIL)
		{
			if (qc)
				SetQueryCompletion(qc, CMDTAG_DROP_TABLE, 0);
			return;
		}
		drop->objects = remaining;
		stmt = copyObject(stmt);
		stmt->utilityStmt = (Node *) drop;
		readOnly = false;
	}
	if (Gp_role != GP_ROLE_EXECUTE && IsA(node, ExplainStmt))
	{
		ExplainStmt *explain = (ExplainStmt *) node;
		Query	   *query = castNode(Query, explain->query);
		Query	   *source = NULL;

		if (query->commandType == CMD_UTILITY && IsA(query->utilityStmt, CreateTableAsStmt))
		{
			CreateTableAsStmt *ctas = (CreateTableAsStmt *) copyObject(query->utilityStmt);
			bool		catalogless = catalogless_option(ctas);

			check_ctas(ctas, catalogless);
			if (catalogless)
				source = castNode(Query, ctas->query);
			else
			{
				/* Pass the sanitized options on to EXPLAIN ANALYZE. */
				stmt = copyObject(stmt);
				node = stmt->utilityStmt;
				explain = castNode(ExplainStmt, node);
				castNode(Query, explain->query)->utilityStmt = (Node *) ctas;
				readOnly = false;
			}
		}
		if (source)
		{
			ListCell   *lc;

			foreach(lc, explain->options)
			{
				DefElem    *option = lfirst_node(DefElem, lc);

				if (strcmp(option->defname, "analyze") == 0 && defGetBoolean(option))
					ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
									errmsg("EXPLAIN ANALYZE is not supported for catalogless writes")));
			}
			explain_write = true;
			stmt = copyObject(stmt);
			explain = (ExplainStmt *) stmt->utilityStmt;
			source = copyObject(source);
			source->parentStmtType = PARENTSTMTTYPE_NONE;
			source->intoPolicy = NULL;
			explain->query = (Node *) source;
			readOnly = false;
		}
	}
	PG_TRY();
	{
		catalogless_deny_references = deny || !allows_queries(node);
		catalogless_planning_write = saved_write || explain_write;
		call_utility(stmt, text, readOnly, context, params, env, dest, qc);
	}
	PG_FINALLY();
	{
		catalogless_deny_references = deny;
		catalogless_planning_write = saved_write;
	}
	PG_END_TRY();
}
