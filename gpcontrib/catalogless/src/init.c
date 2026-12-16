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
#include "fmgr.h"
#include "access/genam.h"
#include "access/table.h"
#include "catalog/objectaccess.h"
#include "catalog/pg_depend.h"
#include "catalog/pg_policy.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_rewrite.h"
#include "cdb/cdbvars.h"
#include "miscadmin.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/snapmgr.h"

PG_MODULE_MAGIC;
void		_PG_init(void);

ProcessUtility_hook_type catalogless_prev_utility;
planner_hook_type catalogless_prev_planner;
set_rel_pathlist_hook_type catalogless_prev_pathlist;
ExecutorStart_hook_type catalogless_prev_start;
bool		catalogless_deny_references = false;
static post_parse_analyze_hook_type previous_post_parse;
static object_access_hook_type previous_object_access;

/*
 * Rule actions, policy expressions and SQL function bodies can bypass
 * post_parse_analyze_hook.  Their dependencies have already been recorded
 * at this point.  SnapshotSelf includes the current command's inserts.
 * The planner replaces the marker before execution. Checking its body
 * cannot prevent a stored (id, name) from binding to a later session.
 */
static void
catalogless_object_access(ObjectAccessType access, Oid classid, Oid objid,
						  int subid, void *arg)
{
	Relation	dep;
	ScanKeyData keys[2];
	SysScanDesc scan;
	HeapTuple	tuple;
	Oid			marker;

	if (previous_object_access)
		previous_object_access(access, classid, objid, subid, arg);
	if ((access != OAT_POST_CREATE && access != OAT_POST_ALTER) ||
		(classid != RewriteRelationId && classid != PolicyRelationId &&
		 classid != ProcedureRelationId) || Gp_role == GP_ROLE_EXECUTE)
		return;
	marker = CataloglessScanFunction();
	if (!OidIsValid(marker))
		return;

	dep = table_open(DependRelationId, AccessShareLock);
	ScanKeyInit(&keys[0], Anum_pg_depend_refclassid, BTEqualStrategyNumber,
				F_OIDEQ, ObjectIdGetDatum(ProcedureRelationId));
	ScanKeyInit(&keys[1], Anum_pg_depend_refobjid, BTEqualStrategyNumber,
				F_OIDEQ, ObjectIdGetDatum(marker));
	scan = systable_beginscan(dep, DependReferenceIndexId, true,
							  SnapshotSelf, 2, keys);
	while (HeapTupleIsValid(tuple = systable_getnext(scan)))
	{
		Form_pg_depend ref = (Form_pg_depend) GETSTRUCT(tuple);

		if (ref->classid == classid && ref->objid == objid)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("catalog objects cannot reference catalogless temp tables")));
	}
	systable_endscan(scan);
	table_close(dep, AccessShareLock);
}

static void
catalogless_post_parse(ParseState *state, Query *query, JumbleState *jumble)
{
	if (previous_post_parse)
		previous_post_parse(state, query, jumble);
	if (catalogless_deny_references && query->commandType != CMD_UTILITY &&
		CataloglessHasQuery(query))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("catalog objects cannot reference catalogless temp tables")));
	if (query->commandType == CMD_UTILITY && IsA(query->utilityStmt, CreateTableAsStmt))
	{
		CreateTableAsStmt *ctas = (CreateTableAsStmt *) query->utilityStmt;

		if (ctas->objtype == OBJECT_MATVIEW && IsA(ctas->query, Query) &&
			CataloglessHasQuery((Query *) ctas->query))
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("catalog objects cannot reference catalogless temp tables")));
	}
}

void
_PG_init(void)
{
	if (!process_shared_preload_libraries_in_progress)
		ereport(ERROR, (errmsg("catalogless must be loaded through shared_preload_libraries"),
						errhint("Add catalogless to shared_preload_libraries on the coordinator and every segment, then restart.")));
	DefineCustomBoolVariable("catalogless.enable",
							 "Enables creation of session-local catalogless temporary results.",
							 NULL, &catalogless_enabled, false, PGC_SUSET, 0, NULL, NULL, NULL);
	previous_object_access = object_access_hook;
	object_access_hook = catalogless_object_access;
	previous_post_parse = post_parse_analyze_hook;
	post_parse_analyze_hook = catalogless_post_parse;
	TempResultStorageInit();
	CataloglessRegisterScanMethods();
	catalogless_prev_utility = ProcessUtility_hook;
	ProcessUtility_hook = CataloglessProcessUtility;
	catalogless_prev_planner = planner_hook;
	planner_hook = CataloglessPlanner;
	catalogless_prev_pathlist = set_rel_pathlist_hook;
	set_rel_pathlist_hook = CataloglessSetRelPathlist;
	catalogless_prev_start = ExecutorStart_hook;
	ExecutorStart_hook = CataloglessExecutorStart;
	CataloglessRegisterParser();
}
