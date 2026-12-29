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
#include "catalog/namespace.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "catalog/pg_collation_d.h"
#include "fmgr.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "parser/parse_type.h"
#include "utils/builtins.h"
#include "utils/inval.h"
#include "utils/syscache.h"
#include "miscadmin.h"

PG_FUNCTION_INFO_V1(catalogless_scan);
Datum
catalogless_scan(PG_FUNCTION_ARGS)
{
	ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					errmsg("catalogless_scan must be replaced by a catalogless custom path")));
	PG_RETURN_NULL();
}

static Oid	marker_oid = InvalidOid;
static bool marker_cached = false;
static uint32 marker_schema_hash;
static uint32 marker_proc_hash;

static void
invalidate_marker(Datum arg, int cacheid, uint32 hashvalue)
{
	/* Unrelated CREATE FUNCTION or CREATE SCHEMA need not evict a miss. */
	if (hashvalue == 0 ||
		(cacheid == NAMESPACENAME && hashvalue == marker_schema_hash) ||
		(cacheid == PROCNAMEARGSNSP && hashvalue == marker_proc_hash))
		marker_cached = false;
}

Oid
CataloglessScanFunction(void)
{
	static bool registered = false;
	Oid			nsp;

	if (marker_cached)
		return marker_oid;

	if (!registered)
	{
		marker_schema_hash = GetSysCacheHashValue1(NAMESPACENAME,
												   CStringGetDatum(CATALOGLESS_SCHEMA));
		CacheRegisterSyscacheCallback(PROCNAMEARGSNSP, invalidate_marker, (Datum) 0);
		CacheRegisterSyscacheCallback(NAMESPACENAME, invalidate_marker, (Datum) 0);
		registered = true;
	}

	/*
	 * Preload runs in databases without the extension, too.  Cache misses
	 * until the function or its schema changes.  Identifying a marker while
	 * inspecting unrelated DDL must not require USAGE on its schema.
	 * Actual function calls still go through normal parser access checks.
	 */
	nsp = get_namespace_oid(CATALOGLESS_SCHEMA, true);
	marker_oid = InvalidOid;
	if (OidIsValid(nsp))
	{
		const Oid	argtypes[] = {INT4OID, TEXTOID};
		oidvector  *args = buildoidvector(argtypes, lengthof(argtypes));
		Datum		name = CStringGetDatum("catalogless_scan");
		HeapTuple	tuple;

		marker_proc_hash = GetSysCacheHashValue3(PROCNAMEARGSNSP, name,
												 PointerGetDatum(args), ObjectIdGetDatum(nsp));
		tuple = SearchSysCache3(PROCNAMEARGSNSP, name,
								PointerGetDatum(args), ObjectIdGetDatum(nsp));
		if (HeapTupleIsValid(tuple))
		{
			Form_pg_proc proc = (Form_pg_proc) GETSTRUCT(tuple);

			if (proc->prokind == PROKIND_FUNCTION)
				marker_oid = proc->oid;
			ReleaseSysCache(tuple);
		}
		pfree(args);
	}
	marker_cached = true;
	return marker_oid;
}

/* Identify the marker even before the planner folds its arguments. */
static bool
is_scan_marker(Node *node)
{
	return IsA(node, FuncExpr) && ((FuncExpr *) node)->funcid == CataloglessScanFunction();
}

TempResultEntry *
CataloglessRTEEntry(RangeTblEntry *rte)
{
	TempResultEntry *entry;
	RangeTblFunction *rtfunc;
	FuncExpr   *func;
	Const	   *id;
	Const	   *name;
	int			i;

	if (rte->rtekind != RTE_FUNCTION || rte->funcordinality || list_length(rte->functions) != 1)
		return NULL;
	rtfunc = linitial_node(RangeTblFunction, rte->functions);
	if (!is_scan_marker(rtfunc->funcexpr))
		return NULL;
	func = (FuncExpr *) rtfunc->funcexpr;
	if (list_length(func->args) != 2 ||
		!IsA(linitial(func->args), Const) || !IsA(lsecond(func->args), Const))
		return NULL;
	id = linitial_node(Const, func->args);
	name = lsecond_node(Const, func->args);
	if (id->constisnull || id->consttype != INT4OID ||
		name->constisnull || name->consttype != TEXTOID)
		return NULL;

	/* The original name is separate from the user-supplied SQL alias. */
	entry = TempResultLookupId(TextDatumGetCString(name->constvalue),
							   DatumGetInt32(id->constvalue));
	/*
	 * A function written in SQL has a call site. Only the provider's
	 * synthetic call should become a scan. Ownership and identity checks
	 * above apply independently of source locations.
	 */
	if (func->location >= 0)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("catalogless_scan is internal to the catalogless extension"),
						errhint("Use FROM %s.%s instead.", CATALOGLESS_SCHEMA,
								quote_identifier(entry->name))));

	if (rtfunc->funccolcount != entry->tupdesc->natts ||
		list_length(rtfunc->funccoltypes) != entry->tupdesc->natts ||
		list_length(rtfunc->funccoltypmods) != entry->tupdesc->natts ||
		list_length(rtfunc->funccolcollations) != entry->tupdesc->natts)
		ereport(ERROR, (errcode(ERRCODE_DATATYPE_MISMATCH),
						errmsg("catalogless scan row type does not match the stored result")));
	for (i = 0; i < entry->tupdesc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(entry->tupdesc, i);

		if (list_nth_oid(rtfunc->funccoltypes, i) != att->atttypid ||
			list_nth_int(rtfunc->funccoltypmods, i) != att->atttypmod ||
			list_nth_oid(rtfunc->funccolcollations, i) != att->attcollation)
			ereport(ERROR, (errcode(ERRCODE_DATATYPE_MISMATCH),
							errmsg("catalogless scan row type does not match the stored result")));
	}
	return entry;
}

/* Only the replacement belongs to us.  The raw statement may be cached. */
static bool
resolve_from(ParseState *pstate, const RangeVar *rv, Node **replacement)
{
	TempResultEntry *entry = TempResultResolve(rv, true);
	RangeFunction *rf;
	FuncCall   *func;
	A_Const    *id,
			   *name;

	if (!entry)
		return false;

	TempResultCheckOwner(entry);
	if (getLockedRefname(pstate, rv->alias ? rv->alias->aliasname : rv->relname))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("SELECT FOR UPDATE/SHARE cannot be applied to a catalogless temp table")));
	if (catalogless_deny_references)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("catalog objects cannot reference catalogless temp tables")));
	if (!OidIsValid(CataloglessScanFunction()))
		ereport(ERROR, (errcode(ERRCODE_UNDEFINED_FUNCTION),
						errmsg("catalogless extension is not installed in this database")));

	id = makeNode(A_Const);
	id->val.ival.type = T_Integer;
	id->val.ival.ival = entry->vid;
	id->location = -1;
	name = makeNode(A_Const);
	name->val.sval.type = T_String;
	name->val.sval.sval = pstrdup(entry->name);
	name->location = -1;
	func = makeFuncCall(list_make2(makeString(CATALOGLESS_SCHEMA), makeString("catalogless_scan")),
						list_make2(id, name), COERCE_EXPLICIT_CALL, -1);
	rf = makeNode(RangeFunction);
	rf->alias = rv->alias ? copyObject(rv->alias) : makeAlias(pstrdup(rv->relname), NIL);
	rf->functions = list_make1(list_make2(func, NIL));
	for (int i = 0; i < entry->tupdesc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(entry->tupdesc, i);
		ColumnDef  *col = makeNode(ColumnDef);

		col->colname = pstrdup(NameStr(att->attname));
		col->typeName = makeTypeNameFromOid(att->atttypid, att->atttypmod);
		col->collOid = att->attcollation;
		col->location = -1;
		rf->coldeflist = lappend(rf->coldeflist, col);
	}
	*replacement = (Node *) rf;
	return true;
}

void
CataloglessRegisterParser(void)
{
	static ParseRelationHooks hooks = {
		.resolveFrom = resolve_from
	};

	register_parse_relation_hooks(&hooks);
}

static bool
has_catalogless_walker(Node *node, void *context)
{
	if (!node)
		return false;
	/* Also catch explicit calls with nonconstant arguments or ROWS FROM. */
	if (is_scan_marker(node))
		return true;
	if (IsA(node, Query))
		return query_tree_walker((Query *) node, has_catalogless_walker, context, 0);
	return expression_tree_walker(node, has_catalogless_walker, context);
}

bool
CataloglessHasQuery(Query *query)
{
	return OidIsValid(CataloglessScanFunction()) &&
		has_catalogless_walker((Node *) query, NULL);
}
