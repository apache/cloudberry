/*-------------------------------------------------------------------------
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 * gp_matview_aux.c
 *
 *
 * IDENTIFICATION
 *	    src/backend/catalog/gp_matview_aux.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "nodes/pg_list.h"
#include "nodes/parsenodes.h"
#include "access/heapam.h"
#include "access/htup.h"
#include "access/htup_details.h"
#include "access/table.h"
#include "access/genam.h"
#include "access/xact.h"
#include "catalog/dependency.h"
#include "catalog/gp_matview_aux.h"
#include "catalog/gp_matview_tables.h"
#include "catalog/partition.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_type.h"
#include "catalog/indexing.h"
#include "cdb/cdbvars.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/inval.h"
#include "utils/rel.h"
#include "utils/relcache.h"
#include "utils/syscache.h"
#include "utils/lsyscache.h"
#include "storage/bufmgr.h"
#include "storage/lockdefs.h"
#include "optimizer/optimizer.h"
#include "optimizer/transform.h"
#include "parser/parsetree.h"
#include "storage/lmgr.h"

static bool extract_base_relids_from_jointree(Node *jtnode, List *rtable,
											   List **relids, bool *has_foreign);

static void InsertMatviewTablesEntries(Oid mvoid, List *relids);

static void RemoveMatviewTablesEntries(Oid mvoid);

static void SetMatviewAuxStatus_guts(Oid mvoid, char status);

static void addRelationMVRefCount(Oid relid, int32 mvrefcount);

static bool LockMatviewAuxTuple(Relation mvauxRel, HeapTuple tuple,
								LockWaitPolicy wait_policy);

static HeapTuple GetLockedMatviewAuxTuple(Relation mvauxRel, Oid mvoid);

/*
 * extract_base_relids_from_jointree
 * Recursively walk a join tree node and collect base relation OIDs.
 *
 * Handles RangeTblRef (leaf), JoinExpr (explicit JOIN), and FromExpr
 * (implicit cross-join / comma-separated FROM list).
 *
 * Returns false if any unsupported RTE kind is found (subquery, function,
 * CTE, etc.). Self-joins are deduplicated via list_append_unique_oid.
 */
static bool
extract_base_relids_from_jointree(Node *jtnode, List *rtable,
								  List **relids, bool *has_foreign)
{
	if (jtnode == NULL)
		return false;

	if (IsA(jtnode, RangeTblRef))
	{
		int				rtindex = ((RangeTblRef *) jtnode)->rtindex;
		RangeTblEntry  *rte = rt_fetch(rtindex, rtable);
		char			relkind;
		bool			can_be_partition;

		if (rte->rtekind != RTE_RELATION)
			return false;

		relkind = get_rel_relkind(rte->relid);

		/*
		 * Allow foreign table here, however we don't know if the data is
		 * up to date or not of the view.
		 * But if users want to query matview instead of query foreign tables
		 * outside CBDB, let them decide with aqumv_allow_foreign_table.
		 */
		if (relkind != RELKIND_RELATION &&
			relkind != RELKIND_PARTITIONED_TABLE &&
			relkind != RELKIND_FOREIGN_TABLE)
			return false;

		if (has_foreign && relkind == RELKIND_FOREIGN_TABLE)
			*has_foreign = true;

		/*
		 * Inherit tables are not supported.
		 */
		can_be_partition = (relkind == RELKIND_PARTITIONED_TABLE) ||
						   get_rel_relispartition(rte->relid);

		if (!can_be_partition &&
			(has_superclass(rte->relid) || has_subclass(rte->relid)))
			return false;

		/* Deduplicate for self-joins (t1 JOIN t1). */
		*relids = list_append_unique_oid(*relids, rte->relid);

		return true;
	}
	else if (IsA(jtnode, JoinExpr))
	{
		JoinExpr   *j = (JoinExpr *) jtnode;

		if (!extract_base_relids_from_jointree(j->larg, rtable, relids, has_foreign))
			return false;
		if (!extract_base_relids_from_jointree(j->rarg, rtable, relids, has_foreign))
			return false;

		return true;
	}
	else if (IsA(jtnode, FromExpr))
	{
		FromExpr   *f = (FromExpr *) jtnode;
		ListCell   *lc;

		foreach(lc, f->fromlist)
		{
			if (!extract_base_relids_from_jointree((Node *) lfirst(lc),
												   rtable, relids, has_foreign))
				return false;
		}

		return true;
	}

	/* Unsupported node type */
	return false;
}

/*
 * GetViewBaseRelids
 * Get all base tables's oid of a query tree.
 * Supports single-table and multi-table (JOIN) queries.
 * Self join tables: t1 join t1, will get only one oid.
 *
 * Return NIL if the query we think it's useless.
 */
List*
GetViewBaseRelids(const Query *viewQuery, bool *has_foreign)
{
	List	*relids = NIL;

	if ((viewQuery->commandType != CMD_SELECT) ||
		(viewQuery->rowMarks != NIL) ||
		(viewQuery->distinctClause != NIL) ||
		(viewQuery->scatterClause != NIL) ||
		(viewQuery->cteList != NIL) ||
		(viewQuery->groupingSets != NIL) ||
		(viewQuery->havingQual != NULL) ||
		(viewQuery->setOperations != NULL) ||
		viewQuery->hasWindowFuncs ||
		viewQuery->hasDistinctOn ||
		viewQuery->hasModifyingCTE ||
		viewQuery->groupDistinct ||
		(viewQuery->parentStmtType == PARENTSTMTTYPE_REFRESH_MATVIEW) ||
		viewQuery->hasSubLinks)
	{
		return NIL;
	}

	if (tlist_has_srf(viewQuery))
	{
		return NIL;
	}

	/*
	 * Use immutable functions for views to ensure strict immutability.
	 * While STABLE functions don't modify the database and return consistent
	 * results for the same arguments within a statement, AQUMV rewrites
	 * the query to new SQL. The behavior with STABLE functions isn't entirely
	 * clear in this context, so we're conservatively requiring IMMUTABLE
	 * functions for now.
	 */
	if (contain_mutable_functions((Node*)viewQuery))
		return NIL;

	if (has_foreign)
		*has_foreign = false;

	if (!extract_base_relids_from_jointree((Node *) viewQuery->jointree,
										   viewQuery->rtable,
										   &relids, has_foreign))
		return NIL;

	return relids;
}

static void
add_view_dependency(Oid mvoid)
{
	ObjectAddress myself, referenced;

	ObjectAddressSet(myself, GpMatviewAuxId, mvoid);
	ObjectAddressSet(referenced, RelationRelationId, mvoid);
	recordDependencyOn(&myself, &referenced, DEPENDENCY_AUTO);
}

/*
 * InsertMatviewAuxEntry
 *  We also insert gp_matview_tables entry here to maintain view.
 */
void
InsertMatviewAuxEntry(Oid mvoid, const Query *viewQuery, bool skipdata)
{
	Relation	mvauxRel;
	HeapTuple	tup;
	bool		nulls[Natts_gp_matview_aux];
	Datum		values[Natts_gp_matview_aux];
	List 		*relids;
	NameData	mvname;
	bool		has_foreign = false;
	char	   *viewsql;

	Assert(OidIsValid(mvoid));

	/* Empty relids means the view is not supported now. */
	relids = GetViewBaseRelids(viewQuery, &has_foreign);
	if (relids == NIL)
		return;
	
	mvauxRel = table_open(GpMatviewAuxId, RowExclusiveLock);

	MemSet(nulls, false, sizeof(nulls));
	MemSet(values, 0, sizeof(values));

	values[Anum_gp_matview_aux_mvoid - 1] = ObjectIdGetDatum(mvoid);

	namestrcpy(&mvname, get_rel_name(mvoid));
	values[Anum_gp_matview_aux_mvname - 1] = NameGetDatum(&mvname);

	values[Anum_gp_matview_aux_has_foreign - 1] = BoolGetDatum(has_foreign);

	viewsql = nodeToString((Node *) copyObject(viewQuery));
	values[Anum_gp_matview_aux_view_query - 1] = CStringGetTextDatum(viewsql);

	if (skipdata)
		values[Anum_gp_matview_aux_datastatus - 1] = CharGetDatum(MV_DATA_STATUS_EXPIRED);
	else
		values[Anum_gp_matview_aux_datastatus - 1] = CharGetDatum(MV_DATA_STATUS_UP_TO_DATE);

	tup = heap_form_tuple(RelationGetDescr(mvauxRel), values, nulls);

	CatalogTupleInsert(mvauxRel, tup);
	
	add_view_dependency(mvoid);

	/* Install view tables entries.*/
	InsertMatviewTablesEntries(mvoid, relids);

	table_close(mvauxRel, RowExclusiveLock);

	CommandCounterIncrement();

	return;
}

/*
 * Insert all relid oids for a materialized view.
 */
static void
InsertMatviewTablesEntries(Oid mvoid, List *relids)
{
	Relation	mtRel;
	HeapTuple	tup;
	bool		nulls[Natts_gp_matview_tables];
	Datum		values[Natts_gp_matview_tables];
	ListCell	*lc;

	mtRel = table_open(GpMatviewTablesId, RowExclusiveLock);
	MemSet(nulls, false, sizeof(nulls));
	MemSet(values, 0, sizeof(values));

	foreach(lc, relids)
	{
		Oid relid = lfirst_oid(lc);
		values[Anum_gp_matview_tables_relid - 1] = ObjectIdGetDatum(relid);
		values[Anum_gp_matview_tables_mvoid - 1] = ObjectIdGetDatum(mvoid);
		tup = heap_form_tuple(RelationGetDescr(mtRel), values, nulls);
		CatalogTupleInsert(mtRel, tup);

		/* update relation's pg_class entry */
		addRelationMVRefCount(relid, 1);
	}

	table_close(mtRel, RowExclusiveLock);
}

/*
 * RemoveMatviewAuxEntryOid
 *	Not all materialized views have a corresponding aux entry.
 *  We will skip those are certainly no used for AQUMV or
 * 	their date is awlays not up to date(ex: has volatile functions).
 */
void
RemoveMatviewAuxEntry(Oid mvoid)
{
	Relation	mvauxRel;
	HeapTuple	tup;

	mvauxRel = table_open(GpMatviewAuxId, RowExclusiveLock);

	tup = GetLockedMatviewAuxTuple(mvauxRel, mvoid);

	/*
	 * The aux entry can be missing even though a pg_depend entry points to
	 * it: gpexpand copies the coordinator catalog to new segments and then
	 * empties gp_matview_aux there, leaving the pg_depend entries behind.
	 * There is nothing to release in that case.
	 */
	if (!HeapTupleIsValid(tup))
	{
		table_close(mvauxRel, RowExclusiveLock);
		return;
	}

	CatalogTupleDelete(mvauxRel, &tup->t_self);

	heap_freetuple(tup);

	RemoveMatviewTablesEntries(mvoid);

	table_close(mvauxRel, RowExclusiveLock);

	CommandCounterIncrement();

	return;
}

static void
RemoveMatviewTablesEntries(Oid mvoid)
{
	Relation	mtRel;
	CatCList   *catlist;
	int			i;
	Oid			relid;

	mtRel = table_open(GpMatviewTablesId, RowExclusiveLock);

	catlist = SearchSysCacheList1(MVTABLESMVRELOID, ObjectIdGetDatum(mvoid));
	for (i = 0; i < catlist->n_members; i++)
	{
		HeapTuple	tuple = &catlist->members[i]->tuple;

		/* This shouldn't happen, in case for that. */
		if (!HeapTupleIsValid(tuple))
			continue;

		/* update relation's pg_class entry */
		relid = ((Form_gp_matview_tables) GETSTRUCT(tuple))->relid;
		addRelationMVRefCount(relid, -1);

		CatalogTupleDelete(mtRel, &tuple->t_self);
	}

	ReleaseSysCacheList(catlist);

	table_close(mtRel, RowExclusiveLock);

	return;
}

/*
 * Set all relative materialized views status if
 * the underlying table's data is changed.
 */
void
SetRelativeMatviewAuxStatus(Oid relid, char status, char direction)
{
	Relation	mvauxRel;
	Relation	mtRel;
	HeapTuple	tup;
	ScanKeyData key;
	SysScanDesc desc;
	List		*base_oids;
	ListCell   *cell;

	/*
	 * Do a quick check if relation has relative materialized views.
	 */
	if (get_rel_relmvrefcount(relid) <= 0 &&
		!get_rel_relispartition(relid))
		return;

	mvauxRel = table_open(GpMatviewAuxId, RowExclusiveLock);

	/* Find all mvoids have relid */
	mtRel = table_open(GpMatviewTablesId, AccessShareLock);

	/*
	 * For partitioned table, transfer status to children.
	 * For patition, transfer status to all ancestors.
	 */
	if (get_rel_relkind(relid) == RELKIND_PARTITIONED_TABLE &&
		(MV_DATA_STATUS_TRANSFER_DIRECTION_ALL == direction ||
		MV_DATA_STATUS_TRANSFER_DIRECTION_DOWN == direction))
		base_oids = find_all_inheritors(relid, NoLock, NULL);
	else
		base_oids = list_make1_oid(relid);

	if (get_rel_relispartition(relid) &&
		(MV_DATA_STATUS_TRANSFER_DIRECTION_ALL == direction ||
		MV_DATA_STATUS_TRANSFER_DIRECTION_UP == direction))
		base_oids = list_concat(base_oids, get_partition_ancestors(relid));

	foreach(cell, base_oids)
	{
		Oid base_oid = lfirst_oid(cell);
		ScanKeyInit(&key,
			Anum_gp_matview_tables_relid,
			BTEqualStrategyNumber, F_OIDEQ, ObjectIdGetDatum(base_oid));
		desc = systable_beginscan(mtRel,
									  GpMatviewTablesRelIndexId,
									  true,
									  NULL, 1, &key);
		while (HeapTupleIsValid(tup = systable_getnext(desc)))
		{
			Form_gp_matview_tables mt = (Form_gp_matview_tables) GETSTRUCT(tup);
			/* Update mv aux status. */
			SetMatviewAuxStatus_guts(mt->mvoid, status);
		}

		systable_endscan(desc);
	}

	table_close(mtRel, AccessShareLock);
	table_close(mvauxRel, RowExclusiveLock);
}

void
SetMatviewAuxStatus(Oid mvoid, char status)
{
	Relation	mvauxRel;
	mvauxRel = table_open(GpMatviewAuxId, RowExclusiveLock);
	SetMatviewAuxStatus_guts(mvoid, status);
	table_close(mvauxRel, RowExclusiveLock);
}

/*
 * This requires caller has opened the table and
 * holds proper locks.
 */
static void
SetMatviewAuxStatus_guts(Oid mvoid, char status)
{
	HeapTuple	tuple;
	HeapTuple	newtuple;
	Relation 	mvauxRel;	
	Datum		valuesAtt[Natts_gp_matview_aux];
	bool		nullsAtt[Natts_gp_matview_aux];
	bool		replacesAtt[Natts_gp_matview_aux];
	char		newstatus;

	switch (status)
	{
		case MV_DATA_STATUS_UP_TO_DATE:
		case MV_DATA_STATUS_UP_REORGANIZED:
		case MV_DATA_STATUS_EXPIRED:
		case MV_DATA_STATUS_EXPIRED_INSERT_ONLY:
			break;
		default:
			ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					errmsg("invalid status: %c", status)));
	}

	if (!IS_QUERY_DISPATCHER())
	{
		ereport(WARNING, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				errmsg("try to modify matview catalog outside QD")));
		return;
	}

	mvauxRel = table_open(GpMatviewAuxId, NoLock);

retry:
	newstatus = status;
	tuple = SearchSysCacheCopy1(MVAUXOID, ObjectIdGetDatum(mvoid));

	/* This could happen, Refresh a matview we didn't install in aux table. */
	if (!HeapTupleIsValid(tuple))
		goto done;

	Form_gp_matview_aux auxform = (Form_gp_matview_aux) GETSTRUCT(tuple);

	/* Nothing to do. */
	if (auxform->datastatus == status)
		goto done;

	/* handle incomming insert only stauts */
	if (status == MV_DATA_STATUS_EXPIRED_INSERT_ONLY)
	{
		switch (auxform->datastatus)
		{
			case MV_DATA_STATUS_EXPIRED:
				goto done; /* keep expired. */
			case MV_DATA_STATUS_UP_TO_DATE:
				break; /* just update. */
			case MV_DATA_STATUS_UP_REORGANIZED:
			{
				/*
				 * Insert comes after VACUUM FULL or CLUSTER.
				 * There are pages reorganized and more date inserted.
				 * Neighter we can use this view as logically up to date
				 * nor fetch  Delta pages on base table.
				 */
				newstatus = MV_DATA_STATUS_EXPIRED;
				break;
			}
			default:
				Assert(false); /* should not get here. */
				break;
		}
	}

	/* handle incomming reorganized stauts */
	if (status == MV_DATA_STATUS_UP_REORGANIZED)
	{
		switch (auxform->datastatus)
		{
			case MV_DATA_STATUS_EXPIRED:
				goto done; /* keep expired. */
			case MV_DATA_STATUS_UP_TO_DATE:
				break; /* just update. */
			case MV_DATA_STATUS_EXPIRED_INSERT_ONLY:
			{
				/*
				 * Reorganize pages, Delta pages can not be
				 * fetched anymore.
				 */
				newstatus = MV_DATA_STATUS_EXPIRED;
				break;
			}
			default:
				Assert(false); /* should not get here. */
				break;
		}
	}

	/*
	 * Another transaction can be changing the status of the same view, for
	 * example because it also writes to the base table.
	 *
	 * REFRESH has already taken the snapshot for its query.  So the new data
	 * of the view will not contain the changes of that transaction, and the
	 * view must not be marked as up to date.  Keep the status, there is no
	 * need to wait.
	 *
	 * All others wait for the other transaction, and then start again with
	 * the status that it has left.
	 */
	if (status == MV_DATA_STATUS_UP_TO_DATE)
	{
		if (!LockMatviewAuxTuple(mvauxRel, tuple, LockWaitSkip))
			goto done;
	}
	else if (!LockMatviewAuxTuple(mvauxRel, tuple, LockWaitBlock))
	{
		heap_freetuple(tuple);
		goto retry;
	}

	MemSet(valuesAtt, 0, sizeof(valuesAtt));
	MemSet(nullsAtt, false, sizeof(nullsAtt));
	MemSet(replacesAtt, false, sizeof(replacesAtt));

	replacesAtt[Anum_gp_matview_aux_datastatus -1] = true;
	valuesAtt[Anum_gp_matview_aux_datastatus - 1] = CharGetDatum(newstatus);

	newtuple = heap_modify_tuple(tuple, RelationGetDescr(mvauxRel),
									  valuesAtt, nullsAtt, replacesAtt);

	CatalogTupleUpdate(mvauxRel, &newtuple->t_self, newtuple);
	heap_freetuple(newtuple);

	/* For partitioned table, we may insert into same rel multiple times. */
	CommandCounterIncrement();

done:
	table_close(mvauxRel, NoLock);
}

/*
 * For SERVERLESS:
 * Could view be used for Append Agg plan?
 * This is only used for Incremental Append Agg plan purpose.
 *
 * If staus is insert only, we could expand Append Agg plan
 * with the view.
 * If status is up to date, we still do that where SeqScan on
 * base table should get zero tuples.
 * But VACUUM FULL and CLUTER commands will change the pages of
 * base table, we could not fetch a Delta pages for Delta SeqScan.
 */
bool
MatviewUsableForAppendAgg(Oid mvoid)
{
	HeapTuple mvauxtup = SearchSysCacheCopy1(MVAUXOID, ObjectIdGetDatum(mvoid));
	if (!HeapTupleIsValid(mvauxtup))
		return false;

	Form_gp_matview_aux auxform = (Form_gp_matview_aux) GETSTRUCT(mvauxtup);
	return ((auxform->datastatus == MV_DATA_STATUS_UP_TO_DATE) || 
			(auxform->datastatus == MV_DATA_STATUS_EXPIRED_INSERT_ONLY));
}

bool
MatviewHasForeignTables(Oid mvoid)
{
	HeapTuple mvauxtup = SearchSysCacheCopy1(MVAUXOID, ObjectIdGetDatum(mvoid));

	/* Not a candidate we recorded. */
	if (!HeapTupleIsValid(mvauxtup))
		return false;

	Form_gp_matview_aux auxform = (Form_gp_matview_aux) GETSTRUCT(mvauxtup);
	return auxform->has_foreign;
}

/*
 * Is the view data up to date?
 * In most cases, we should use this function to check if view
 * data status is up to date.
 * 
 * We include the cases VACUUM FULL/CLUSTER on base tables.
 * Their data is logically not changed.
 */
bool
MatviewIsGeneralyUpToDate(Oid mvoid)
{
	HeapTuple mvauxtup = SearchSysCacheCopy1(MVAUXOID, ObjectIdGetDatum(mvoid));

	/* Not a candidate we recorded. */
	if (!HeapTupleIsValid(mvauxtup))
		return false;

	Form_gp_matview_aux auxform = (Form_gp_matview_aux) GETSTRUCT(mvauxtup);
	return ((auxform->datastatus == MV_DATA_STATUS_UP_TO_DATE) || 
			(auxform->datastatus == MV_DATA_STATUS_UP_REORGANIZED));
}

bool
MatviewIsUpToDate(Oid mvoid)
{
	HeapTuple mvauxtup = SearchSysCacheCopy1(MVAUXOID, ObjectIdGetDatum(mvoid));

	/* Not a candidate we recorded. */
	if (!HeapTupleIsValid(mvauxtup))
		return false;

	Form_gp_matview_aux auxform = (Form_gp_matview_aux) GETSTRUCT(mvauxtup);
	return (auxform->datastatus == MV_DATA_STATUS_UP_TO_DATE);
}

static void
addRelationMVRefCount(Oid relid, int32 mvrefcount)
{
	Relation	pgrel;
	HeapTuple	tuple;
	ItemPointerData otid;

	pgrel = table_open(RelationRelationId, RowExclusiveLock);
	/*
	 * Update relation's pg_class entry.
	 */
	tuple = SearchSysCacheLockedCopy1(RELOID,
									  ObjectIdGetDatum(relid));
	if (!HeapTupleIsValid(tuple))
		elog(ERROR, "cache lookup failed for relation %u", relid);

	otid = tuple->t_self;
	((Form_pg_class) GETSTRUCT(tuple))->relmvrefcount += mvrefcount;

	CatalogTupleUpdate(pgrel, &otid, tuple);

	UnlockTuple(pgrel, &otid, InplaceUpdateTupleLock);

	table_close(pgrel, RowExclusiveLock);
}

/*
 * Rename matview's name in gp_matview_aux.
 */
void
mvaux_rename(Oid mvoid, char* newname)
{
	HeapTuple	tuple;
	HeapTuple	newtuple;
	Relation 	mvauxRel;
	NameData	mvname;
	Datum		valuesAtt[Natts_gp_matview_aux];
	bool		nullsAtt[Natts_gp_matview_aux];
	bool		replacesAtt[Natts_gp_matview_aux];

	mvauxRel = table_open(GpMatviewAuxId, RowExclusiveLock);

	tuple = GetLockedMatviewAuxTuple(mvauxRel, mvoid);

	if (!HeapTupleIsValid(tuple))
	{
		table_close(mvauxRel, RowExclusiveLock);
		return;
	}

	MemSet(valuesAtt, 0, sizeof(valuesAtt));
	MemSet(nullsAtt, false, sizeof(nullsAtt));
	MemSet(replacesAtt, false, sizeof(replacesAtt));

	replacesAtt[Anum_gp_matview_aux_mvname -1] = true;

	namestrcpy(&mvname, newname);
	valuesAtt[Anum_gp_matview_aux_mvname - 1] = NameGetDatum(&mvname);

	newtuple = heap_modify_tuple(tuple, RelationGetDescr(mvauxRel),
									  valuesAtt, nullsAtt, replacesAtt);

	CatalogTupleUpdate(mvauxRel, &newtuple->t_self, newtuple);
	heap_freetuple(newtuple);
	table_close(mvauxRel, RowExclusiveLock);

	CommandCounterIncrement();
}

/*
 * Lock a gp_matview_aux tuple before updating or deleting it.
 *
 * All transactions that write to the base tables of a view can update the
 * same tuple, and this must not be an error.  CatalogTupleUpdate() would wait
 * for the other transaction, and then fail with "tuple concurrently updated".
 *
 * Returns false if the tuple is no longer the latest version, or if it is
 * locked and wait_policy is LockWaitSkip.
 */
static bool
LockMatviewAuxTuple(Relation mvauxRel, HeapTuple tuple,
					LockWaitPolicy wait_policy)
{
	HeapTupleData locktup;
	Buffer		buf = InvalidBuffer;
	TM_FailureData tmfd;
	TM_Result	result;

	locktup.t_self = tuple->t_self;
	result = heap_lock_tuple(mvauxRel, &locktup, GetCurrentCommandId(true),
							 LockTupleExclusive, wait_policy,
							 false, /* follow_updates */
							 &buf, &tmfd);
	if (BufferIsValid(buf))
		ReleaseBuffer(buf);

	switch (result)
	{
		case TM_Ok:
			return true;

		case TM_WouldBlock:
			return false;

		case TM_Updated:
		case TM_Deleted:

			/*
			 * The other transaction sends its invalidation messages after the
			 * commit, but before it releases its locks.  Wait for that, so
			 * that the caller does not find the old tuple in the syscache
			 * again.
			 */
			if (wait_policy == LockWaitBlock)
			{
				XactLockTableWait(tmfd.xmax, NULL, NULL, XLTW_None);
				AcceptInvalidationMessages();
			}
			return false;

		default:
			elog(ERROR, "unexpected heap_lock_tuple status: %u", result);
			return false;		/* keep compiler quiet */
	}
}

/*
 * Get a copy of the latest version of a gp_matview_aux tuple, and lock it.
 * Returns NULL if there is none.
 */
static HeapTuple
GetLockedMatviewAuxTuple(Relation mvauxRel, Oid mvoid)
{
	HeapTuple	tuple;

	for (;;)
	{
		tuple = SearchSysCacheCopy1(MVAUXOID, ObjectIdGetDatum(mvoid));

		if (!HeapTupleIsValid(tuple) ||
			LockMatviewAuxTuple(mvauxRel, tuple, LockWaitBlock))
			return tuple;

		heap_freetuple(tuple);
	}
}
