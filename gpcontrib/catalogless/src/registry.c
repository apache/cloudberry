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

/*-------------------------------------------------------------------------
 *
 * registry.c
 *	  session-level registry for "catalogless" temp tables
 *	  created via CREATE TEMP TABLE ... WITH (catalogless) AS SELECT.
 *
 *	  See gpcontrib/catalogless/include/catalogless.h for an overview.
 *
 * IDENTIFICATION
 *	  gpcontrib/catalogless/src/registry.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/transam.h"
#include "access/xact.h"
#include "catalog/catalog.h"
#include "catalog/namespace.h"
#include "catalog/pg_type.h"
#include "catalogless.h"
#include "cdb/cdbvars.h"
#include "commands/dbcommands.h"
#include "miscadmin.h"
#include "nodes/pg_list.h"
#include "nodes/plannodes.h"
#include "storage/ipc.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/hsearch.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/plancache.h"
#include "utils/syscache.h"

/*
 * GUC: defined here, registered in _PG_init.  Superuser-only kill-switch
 * for creation (default off); the per-object trigger is the CTAS
 * WITH (catalogless) option.  Lookups do not depend on it, so turning it
 * off never changes what an existing name resolves to.
 */
bool		catalogless_enabled = false;

static HTAB *tempResultHash = NULL;
static int32 tempResultIdCounter = 0;
static bool tempResultXactCbRegistered = false;
static bool have_changes = false;
static int32 registry_session;
static TransactionId prepared_xid = InvalidTransactionId;

/* A reference lives as long as its executor, even before a remote scan opens. */
typedef struct TempResultQueryRef
{
	MemoryContextCallback callback;
	int32		vid;
} TempResultQueryRef;

static void TempResultSubXactCallback(SubXactEvent event,
									  SubTransactionId mySubid, SubTransactionId parentSubid, void *arg);
static TempResultEntry *TempResultFindId(int32 vid);

static void TempResultXactCallback(XactEvent event, void *arg);
static void forget_entry(TempResultEntry *entry);
static void TempResultExit(int code, Datum arg);
static void TempResultReleaseQueryRef(void *arg);

/*
 * A prepared FROM item may become a catalog relation even though the old
 * plan has no dependency on its OID. Remember the RELNAMENSP keys that
 * could supersede a session name. A collision only causes an extra reset.
 * No catalog access or allocation is needed in the invalidation callback.
 */
static uint64 watched_names[512];	/* 4 KiB per backend, one bit per hash bucket */

static inline uint64 *
watch_word(uint32 hashvalue)
{
	return &watched_names[(hashvalue / 64) % lengthof(watched_names)];
}

static inline uint64
watch_bit(uint32 hashvalue)
{
	return UINT64CONST(1) << (hashvalue % 64);
}

static void
catalog_name_change(Datum arg, int cacheid, uint32 hashvalue)
{
	if (hashvalue == 0 || (*watch_word(hashvalue) & watch_bit(hashvalue)))
	{
		MemSet(watched_names, 0, sizeof(watched_names));
		ResetPlanCache();
	}
}

void
TempResultEnsureHash(void)
{
	if (tempResultHash == NULL)
	{
		HASHCTL		ctl;

		/* Virtual ids allow a hidden DROP and a new table with the same name. */
		MemSet(&ctl, 0, sizeof(ctl));
		ctl.keysize = sizeof(int32);
		ctl.entrysize = sizeof(TempResultEntry);
		ctl.hcxt = TopMemoryContext;
		tempResultHash = hash_create("catalogless temp result registry",
									 16, &ctl, HASH_ELEM | HASH_CONTEXT | HASH_BLOBS);
	}

	if (!tempResultXactCbRegistered)
	{
		if (Gp_role != GP_ROLE_EXECUTE)
			CacheRegisterSyscacheCallback(RELNAMENSP, catalog_name_change, (Datum) 0);
		before_shmem_exit(TempResultExit, 0);
		RegisterXactCallback(TempResultXactCallback, NULL);
		RegisterSubXactCallback(TempResultSubXactCallback, NULL);
		tempResultXactCbRegistered = true;
	}
}

bool
TempResultHasEntries(void)
{
	if (!tempResultHash || !hash_get_num_entries(tempResultHash))
		return false;

	/* Cloudberry resets the session and drops its temp schema on gang loss. */
	if (Gp_role == GP_ROLE_DISPATCH && registry_session != gp_session_id)
	{
		HASH_SEQ_STATUS status;
		TempResultEntry *entry;

		hash_seq_init(&status, tempResultHash);
		while ((entry = hash_seq_search(&status)) != NULL)
			forget_entry(entry);
		have_changes = false;
		ResetPlanCache();
		return false;
	}
	return true;
}

/*
 * Scan the bounded session registry. Dropped identities may share their
 * names with visible replacements until the transaction ends.
 */
TempResultEntry *
TempResultLookup(const char *name)
{
	HASH_SEQ_STATUS status;
	TempResultEntry *entry;

	if (!name || !TempResultHasEntries())
		return NULL;
	hash_seq_init(&status, tempResultHash);
	while ((entry = hash_seq_search(&status)) != NULL)
	{
		if (entry->drop_subid == InvalidSubTransactionId && strcmp(entry->name, name) == 0)
		{
			hash_seq_term(&status);
			return entry;
		}
	}
	return NULL;
}

static TempResultEntry *
TempResultFindId(int32 vid)
{
	return tempResultHash ? hash_search(tempResultHash, &vid, HASH_FIND, NULL) : NULL;
}

void
TempResultCheckOwner(const TempResultEntry *entry)
{
	if (!has_privs_of_role(GetUserId(), entry->owner))
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("must be owner of catalogless temp table \"%s\"", entry->name)));
}

/*
 * Look up a catalogless temp table by name and verify that it is still the
 * same table (virtual id) that the caller resolved earlier.
 */
TempResultEntry *
TempResultLookupId(const char *name, int32 vid)
{
	TempResultEntry *entry = TempResultHasEntries() ? TempResultFindId(vid) : NULL;

	if (entry == NULL || entry->drop_subid != InvalidSubTransactionId ||
		strcmp(entry->name, name) != 0)
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_TABLE),
				 errmsg("catalogless temp table \"%s\" no longer exists", name),
				 errdetail("The table was dropped or recreated after the statement was parsed.")));
	TempResultCheckOwner(entry);
	if (Gp_role != GP_ROLE_EXECUTE && entry->creating)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("catalogless temp table \"%s\" is still being created", name)));
	return entry;
}

/*
 * Only explicitly qualified references can name a result. In particular,
 * adding the extension schema to search_path must not expose bare names.
 * The FROM provider sees only catalog misses. Utility commands must check
 * schema access and give real relations the same precedence themselves.
 */
TempResultEntry *
TempResultResolve(const RangeVar *rv, bool catalog_checked)
{
	TempResultEntry *entry;
	Oid			nsp;

	if (Gp_role == GP_ROLE_EXECUTE || rv->schemaname == NULL ||
		strcmp(rv->schemaname, CATALOGLESS_SCHEMA) != 0)
		return NULL;

	entry = TempResultLookup(rv->relname);
	if (!entry)
		return NULL;
	if (rv->catalogname != NULL &&
		strcmp(rv->catalogname, get_database_name(MyDatabaseId)) != 0)
		return NULL;

	if (catalog_checked)
	{
		uint32		hashvalue;

		/* Invalidate a saved plan if a real namesake appears here. */
		nsp = get_namespace_oid(CATALOGLESS_SCHEMA, false);
		hashvalue = GetSysCacheHashValue2(RELNAMENSP, CStringGetDatum(rv->relname),
										 ObjectIdGetDatum(nsp));
		*watch_word(hashvalue) |= watch_bit(hashvalue);
	}
	else
	{
		nsp = LookupExplicitNamespace(CATALOGLESS_SCHEMA, true);
		if (!OidIsValid(nsp) || OidIsValid(get_relname_relid(rv->relname, nsp)))
			return NULL;
	}
	return entry;
}

/*
 * Assign a new per-session virtual id (QD only).
 */
int32
TempResultAssignId(void)
{
	if (tempResultIdCounter == PG_INT32_MAX)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("out of catalogless temp table ids in this session")));
	return ++tempResultIdCounter;
}

void
TempResultCheckCanCreate(void)
{
	if (!OidIsValid(CataloglessScanFunction()))
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("catalogless extension is not installed in this database"),
						errhint("Run CREATE EXTENSION catalogless before creating catalogless tables.")));
	/* No catalog object or temporary namespace is created. */
	(void) LookupExplicitNamespace(CATALOGLESS_SCHEMA, false);
	if (InSecurityRestrictedOperation())
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("cannot create temporary table within security-restricted operation")));

	if (!catalogless_enabled)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("catalogless temp tables are disabled"),
				 errhint("A superuser can enable them with catalogless.enable.")));
}

/*
 * Register a new catalogless temp table.  tupdesc and policy are copied
 * into TopMemoryContext.
 */
TempResultEntry *
TempResultRegister(const char *name, int32 vid, TupleDesc tupdesc,
				   GpPolicy *policy, OnCommitAction oncommit)
{
	TempResultEntry *entry;
	TupleDesc	tupdesc_copy;
	GpPolicy   *policy_copy;
	bool		found;
	MemoryContext oldcxt;

	Assert(name != NULL);

	if (TempResultLookup(name))
		ereport(ERROR, (errcode(ERRCODE_DUPLICATE_TABLE),
						errmsg("relation \"%s\" already exists", name)));
	TempResultEnsureHash();

	if (hash_get_num_entries(tempResultHash) >= TEMPRESULT_MAX_ENTRIES)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("too many catalogless temp tables in this session"),
				 errdetail("At most %d catalogless temp tables can exist at the same time.",
						   TEMPRESULT_MAX_ENTRIES)));

	/* No pg_depend rows exist: restrict metadata to immutable built-in types. */
	for (int i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, i);

		if (att->atttypid >= FirstNormalObjectId ||
			get_typtype(att->atttypid) == TYPTYPE_COMPOSITE ||
			att->atttypid == RECORDOID || att->atttypid == RECORDARRAYOID)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("type %s is not supported in catalogless temp tables",
							format_type_be(att->atttypid)),
					 errdetail("Only built-in non-composite types are supported because catalogless tables have no catalog dependencies.")));
		if (att->attcollation >= FirstNormalObjectId)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("user-defined collations are not supported in catalogless temp tables")));
	}
	for (int i = 0; i < policy->nattrs; i++)
		if (policy->opclasses[i] >= FirstNormalObjectId)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("user-defined distribution operator classes are not supported in catalogless temp tables")));

	/* allocate everything first, so a failure cannot leave a bogus entry */
	oldcxt = MemoryContextSwitchTo(TopMemoryContext);
	tupdesc_copy = CreateTupleDescCopy(tupdesc);
	policy_copy = GpPolicyCopy(policy);
	MemoryContextSwitchTo(oldcxt);

	entry = (TempResultEntry *) hash_search(tempResultHash, &vid,
											HASH_ENTER, &found);
	if (found)
	{
		FreeTupleDesc(tupdesc_copy);
		pfree(policy_copy);
		ereport(ERROR,
				(errcode(ERRCODE_DUPLICATE_TABLE),
				 errmsg("relation \"%s\" already exists", name)));
	}

	strlcpy(entry->name, name, sizeof(entry->name));
	entry->owner = GetUserId();
	entry->vid = vid;
	entry->tupdesc = tupdesc_copy;
	entry->policy = policy_copy;
	entry->oncommit = oncommit;
	entry->create_subid = GetCurrentSubTransactionId();
	entry->drop_subid = InvalidSubTransactionId;
	registry_session = gp_session_id;
	have_changes = true;
	entry->rowcount = 0;
	entry->writer = NULL;
	entry->creating = true;
	entry->active_readers = 0;

	/* cached plans may have resolved this name to something else */
	if (Gp_role != GP_ROLE_EXECUTE)
		ResetPlanCache();

	return entry;
}

/*
 * Pin results on the QD for the entire executor lifetime.  A cursor can open
 * its segment files lazily. Tracking only local handles would let DROP remove
 * files that the cursor still needs.
 *
 * The query-context callback also runs if executor startup or execution fails
 * and ExecEnd is skipped.  Save the identity, not an entry pointer: transaction
 * cleanup can remove the registry entry before the context is deleted.
 */
void
TempResultAcquireRef(const char *name, int32 vid, MemoryContext querycontext)
{
	TempResultEntry *entry = TempResultLookupId(name, vid);
	TempResultQueryRef *ref = MemoryContextAlloc(querycontext, sizeof(*ref));

	Assert(Gp_role != GP_ROLE_EXECUTE);
	ref->vid = entry->vid;
	ref->callback.func = TempResultReleaseQueryRef;
	ref->callback.arg = ref;
	MemoryContextRegisterResetCallback(querycontext, &ref->callback);
	entry->active_readers++;
}

static void
TempResultReleaseQueryRef(void *arg)
{
	TempResultQueryRef *ref = (TempResultQueryRef *) arg;
	TempResultEntry *entry = TempResultFindId(ref->vid);

	if (entry != NULL)
	{
		Assert(entry->active_readers > 0);
		entry->active_readers--;
	}
}

static void
check_not_in_use(const TempResultEntry *entry)
{
	if (entry->creating)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_IN_USE),
				 errmsg("catalogless temp table \"%s\" is being written", entry->name)));
	if (entry->active_readers > 0)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_IN_USE),
				 errmsg("cannot DROP TABLE \"%s\" because it is being used by active queries in this session",
						entry->name)));
}

void
TempResultCheckCanDrop(const TempResultEntry *entry)
{
	TempResultCheckOwner(entry);
	check_not_in_use(entry);
}

/*
 * Resolve every DROP target on the QD before removing any entries.  Carry its
 * virtual id to all QEs, including those outside the policy.
 * Zero marks an ordinary catalog object.  Keep the list parallel to objects.
 */
List *
TempResultResolveDrop(DropStmt *stmt)
{
	List	   *ids = NIL;
	ListCell   *lc;

	Assert(Gp_role != GP_ROLE_EXECUTE);
	Assert(stmt->removeType == OBJECT_TABLE);
	foreach(lc, stmt->objects)
	{
		RangeVar   *rv = makeRangeVarFromNameList(lfirst(lc));
		TempResultEntry *entry = TempResultResolve(rv, false);

		if (entry != NULL)
			TempResultCheckCanDrop(entry);
		ids = lappend_int(ids, entry != NULL ? entry->vid : 0);
	}
	return ids;
}

/* Release names and paths before the VFD layer closes interXact files. */
static void
TempResultExit(int code, Datum arg)
{
	HASH_SEQ_STATUS status;
	TempResultEntry *entry;

	hash_seq_init(&status, tempResultHash);
	while ((entry = hash_seq_search(&status)) != NULL)
		forget_entry(entry);
}

static void
forget_entry(TempResultEntry *entry)
{
	int32		vid = entry->vid;
	TupleDesc	tupdesc = entry->tupdesc;
	GpPolicy   *policy = entry->policy;

	TempResultCloseWriter(entry);
	FreeTupleDesc(tupdesc);
	pfree(policy);
	hash_search(tempResultHash, &vid, HASH_REMOVE, NULL);
}

/* A result created and dropped in one subtransaction cannot reappear. */
static void
hide_entry(TempResultEntry *entry)
{
	Assert(entry->drop_subid == InvalidSubTransactionId);
	have_changes = true;
	entry->drop_subid = GetCurrentSubTransactionId();
	if (entry->create_subid == entry->drop_subid)
		forget_entry(entry);
}

/* DISCARD TEMP covers the whole session, including objects of SET ROLE. */
void
TempResultDiscard(void)
{
	HASH_SEQ_STATUS status;
	TempResultEntry *entry;

	if (!TempResultHasEntries())
		return;
	hash_seq_init(&status, tempResultHash);
	while ((entry = hash_seq_search(&status)) != NULL)
	{
		if (entry->drop_subid == InvalidSubTransactionId)
		{
			check_not_in_use(entry);
			hide_entry(entry);
		}
	}
	if (Gp_role != GP_ROLE_EXECUTE)
		ResetPlanCache();
}

/*
 * DROP TABLE of a catalogless temp table.  Runs on the QD and, through the
 * dispatched DROP statement, on the QE writers.
 */
void
TempResultRemove(const char *name, int32 vid)
{
	TempResultEntry *entry;

	entry = TempResultLookup(name);
	/* A duplicate DROP target is already hidden. */
	if (entry == NULL)
		return;

	entry = TempResultLookupId(name, vid);
	TempResultCheckCanDrop(entry);

	hide_entry(entry);
	if (Gp_role != GP_ROLE_EXECUTE)
		ResetPlanCache();
}

/*
 * RELEASE reparents both changes. ROLLBACK removes new identities and
 * restores dropped ones, independently of the order of the hash scan.
 * At top-level commit the WAL record is durable, so cleanup must not ERROR.
 */
static void
finish_changes(bool commit, SubTransactionId subid, SubTransactionId parent)
{
	HASH_SEQ_STATUS status;
	TempResultEntry *entry;
	bool		top = parent == InvalidSubTransactionId;
	bool		names_changed = false;

	if (!have_changes)
		return;
	hash_seq_init(&status, tempResultHash);
	while ((entry = hash_seq_search(&status)) != NULL)
	{
		bool		created = entry->create_subid == subid;
		bool		dropped = entry->drop_subid == subid;

		if (!created && !dropped)
			continue;
		if (!commit)
		{
			if (created)
				forget_entry(entry);
			else
				entry->drop_subid = InvalidSubTransactionId;
			names_changed = true;
		}
		else if (!top)
		{
			if (created)
				entry->create_subid = parent;
			if (dropped)
				entry->drop_subid = parent;
			if (entry->create_subid == entry->drop_subid)
				forget_entry(entry);
		}
		else if (dropped || entry->oncommit == ONCOMMIT_DROP)
		{
			names_changed |= !dropped;
			forget_entry(entry);
		}
		else
			entry->create_subid = InvalidSubTransactionId;
	}
	if (top)
		have_changes = false;
	if (names_changed && Gp_role != GP_ROLE_EXECUTE)
		ResetPlanCache();
}

static void
TempResultXactCallback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_PRE_PREPARE:
			if (have_changes && Gp_role != GP_ROLE_EXECUTE)
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
								errmsg("cannot prepare a transaction that changed catalogless temp tables")));
			TempResultCloseReaders();
			break;
		case XACT_EVENT_PREPARE:

			/*
			 * A writer QE receives a second command to finish its prepared
			 * transaction. Both COMMIT PREPARED and ROLLBACK PREPARED commit
			 * that command. Keep both subids until the XID has a decision.
			 */
			if (have_changes)
				prepared_xid = GetTopTransactionIdIfAny();
			break;
		case XACT_EVENT_PRE_COMMIT:
		case XACT_EVENT_ABORT:
			TempResultCloseReaders();

			/*
			 * The command finishing a prepared transaction can itself fail
			 * after the prepared XID committed.  Follow its CLOG status even
			 * on abort.  Ordinary commits still wait for XACT_EVENT_COMMIT.
			 */
			if (TransactionIdIsValid(prepared_xid) || event == XACT_EVENT_ABORT)
			{
				bool		committed = TransactionIdIsValid(prepared_xid) &&
					TransactionIdDidCommit(prepared_xid);

				prepared_xid = InvalidTransactionId;
				finish_changes(committed, TopSubTransactionId, InvalidSubTransactionId);
			}
			break;
		case XACT_EVENT_COMMIT:
			finish_changes(true, TopSubTransactionId, InvalidSubTransactionId);
			break;
		default:
			break;
	}
}

void
TempResultPublish(TempResultEntry *entry, int64 rowcount)
{
	Assert(entry->creating);
	Assert(Gp_role == GP_ROLE_DISPATCH || entry->writer != NULL);
	entry->rowcount = rowcount;
	entry->creating = false;
}

/* Writer QEs receive the same distributed subtransaction boundaries as QD. */
static void
TempResultSubXactCallback(SubXactEvent event, SubTransactionId mySubid,
						  SubTransactionId parentSubid, void *arg)
{
	if (event == SUBXACT_EVENT_COMMIT_SUB || event == SUBXACT_EVENT_ABORT_SUB)
		finish_changes(event == SUBXACT_EVENT_COMMIT_SUB, mySubid, parentSubid);
}
