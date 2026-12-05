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
 * builtin_catalog.c
 *	  The Builtin catalog: each table's current version, kept on the
 *	  coordinator.
 *
 * The rows live in iceberg_builtin_head, an ordinary table the extension
 * creates.  It exists on every node, as every table does, but only the
 * coordinator's copy is ever written: this file reaches it through the heap
 * directly, the way the server reaches a catalog, rather than through a
 * query, which would be dispatched to the segments and find nothing there.
 * The segments never need a HEAD; the coordinator puts it in the plan.
 *
 * Reads take a fresh snapshot each time (the catalog snapshot, which for a
 * relation that is not a catalog is never reused), so they see every
 * committed HEAD and this transaction's own changes, whatever the isolation
 * level.  That is what a pointer swap has to compare against.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/meta/engine_builtin/builtin_catalog.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/genam.h"
#include "access/heapam.h"
#include "access/htup_details.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "catalog/indexing.h"
#include "cdb/cdbvars.h"
#include "commands/extension.h"
#include "common/dl_err.h"
#include "common/file_system_wrapper.h"
#include "foreign/foreign.h"
#include "funcapi.h"
#include "iceberg_catalog_fdw/iceberg_catalog_option.h"
#include "iceberg_volume_fdw/iceberg_volume_option.h"
#include "meta/engine_builtin/builtin_catalog.h"
#include "meta/iceberg_meta_engine.h"
#include "miscadmin.h"
#include "storage/bufmgr.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"

#define BUILTIN_HEAD_TABLE		"iceberg_builtin_head"
#define BUILTIN_HEAD_INDEX		"iceberg_builtin_head_pkey"

#define Natts_builtin_head					4
#define Anum_builtin_head_relid				1
#define Anum_builtin_head_table_uuid		2
#define Anum_builtin_head_metadata_location	3
#define Anum_builtin_head_database_oid		4

/* A purge that waits for the commit of the DROP that asked for it. */
typedef struct PendingPurge
{
	int			nest_level;		/* subtransaction that asked for it */
	MetaCtx		ctx;			/* everything the call needs, copied: by
								 * commit time the servers may be gone */
	DatalakeLocation volume_location;
	char	  **extra_paths;	/* uncommitted tx files relative to base */
	int			n_extra_paths;
	struct PendingPurge *next;
} PendingPurge;

/* In TopTransactionContext, so it goes away with the transaction. */
static PendingPurge *pending_purges = NULL;

PG_FUNCTION_INFO_V1(iceberg_builtin_heads);

static Oid
builtin_head_relation(const char *name, bool missing_ok)
{
	Oid			extoid;
	Oid			relid;

	extoid = get_extension_oid("datalake_fdw", missing_ok);
	if (!OidIsValid(extoid))
		return InvalidOid;

	relid = get_relname_relid(name, get_extension_schema(extoid));
	if (!OidIsValid(relid) && !missing_ok)
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_TABLE),
				 errmsg("datalake_fdw: relation \"%s\" is missing", name),
				 errhint("Recreate the extension.")));
	return relid;
}

/*
 * The table's row, copied, or NULL, whichever database created the table.
 * When `snapshot` is NULL, systable uses the catalog snapshot (taken anew for
 * a non-catalog relation), which write and locking paths need; read paths
 * pass the active MVCC snapshot.
 */
static HeapTuple
builtin_head_fetch_any(Relation rel, Oid indexoid, Oid relid, Snapshot snapshot)
{
	ScanKeyData key;
	SysScanDesc scan;
	HeapTuple	tuple;

	ScanKeyInit(&key,
				Anum_builtin_head_relid,
				BTEqualStrategyNumber, F_OIDEQ,
				ObjectIdGetDatum(relid));

	scan = systable_beginscan(rel, indexoid, true, snapshot, 1, &key);
	tuple = systable_getnext(scan);
	if (HeapTupleIsValid(tuple))
		tuple = heap_copytuple(tuple);
	systable_endscan(scan);

	return tuple;
}

static Oid
builtin_head_database(Relation rel, HeapTuple tuple)
{
	bool		isnull;
	Datum		value;

	value = heap_getattr(tuple, Anum_builtin_head_database_oid,
						 RelationGetDescr(rel), &isnull);
	if (isnull)
		elog(ERROR, "datalake_fdw: %s has a null in column %d",
			 BUILTIN_HEAD_TABLE, Anum_builtin_head_database_oid);
	return DatumGetObjectId(value);
}

/*
 * The table's row, as builtin_head_fetch_any() finds it, refused when another
 * database created the table: this database is a copy of that one, made with
 * CREATE DATABASE ... TEMPLATE, which copied the row but not the files it
 * points at.  Reading the table here would read the other database's table,
 * and moving its HEAD would change it.
 */
static HeapTuple
builtin_head_fetch(Relation rel, Oid indexoid, Oid relid, Snapshot snapshot)
{
	HeapTuple	tuple = builtin_head_fetch_any(rel, indexoid, relid, snapshot);

	if (HeapTupleIsValid(tuple) &&
		builtin_head_database(rel, tuple) != MyDatabaseId)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("iceberg table \"%s\" was created in another database",
						get_rel_name(relid)),
				 errdetail("The table's files belong to the database it was created in.  "
						   "A database holding lake tables cannot be copied with "
						   "CREATE DATABASE ... TEMPLATE."),
				 errhint("Drop the table in this database.")));
	return tuple;
}

static char *
builtin_head_text(Relation rel, HeapTuple tuple, int attnum)
{
	bool		isnull;
	Datum		value;

	value = heap_getattr(tuple, attnum, RelationGetDescr(rel), &isnull);
	if (isnull)
		elog(ERROR, "datalake_fdw: %s has a null in column %d",
			 BUILTIN_HEAD_TABLE, attnum);
	return TextDatumGetCString(value);
}

static void
builtin_head_copy(Relation rel, HeapTuple tuple, BuiltinHead *out)
{
	out->table_uuid = builtin_head_text(rel, tuple, Anum_builtin_head_table_uuid);
	out->metadata_location =
		builtin_head_text(rel, tuple, Anum_builtin_head_metadata_location);
	out->database_oid = builtin_head_database(rel, tuple);
}

static void
require_coordinator(const char *what)
{
	if (!IS_QUERY_DISPATCHER())
		elog(ERROR, "datalake_fdw: %s runs on the coordinator only", what);
}

bool
builtin_catalog_serves(const IcebergTableInfo *info)
{
	int			i;

	for (i = 0; i < info->n_catalog_props; i++)
	{
		if (strcmp(info->catalog_props[i].key,
				   DATALAKE_ICEBERG_CATALOG_SERVER_TYPE) == 0)
			return pg_strcasecmp(info->catalog_props[i].value,
								 DATALAKE_ICEBERG_CATALOG_SERVER_TYPE_BUILTIN) == 0;
	}
	return false;
}

/*
 * A name as a path segment: what is not a letter, a digit, '_' or '-' becomes
 * '_'.  The name only makes the directory recognisable, the relation OID after
 * it is what makes it unique, so nothing is lost by flattening -- and a schema
 * called ".." must not lead out of the volume.
 */
static void
append_path_segment(StringInfo buf, const char *name)
{
	const char *p;

	for (p = name; *p != '\0'; p++)
	{
		char		c = *p;

		if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') || c == '_' || c == '-')
			appendStringInfoChar(buf, c);
		else
			appendStringInfoChar(buf, '_');
	}
}

/*
 * Where a new table goes: <volume base_path>/<schema>/<table>_<relid>.
 *
 * The OID keeps two tables apart that once had the same name: one dropped
 * without purge leaves its files, and the engine refuses to create a table
 * where one already is.
 */
static char *
builtin_table_location(Oid relid, const IcebergTableInfo *info,
					   const IcebergVolumeOptions *volume)
{
	StringInfoData buf;
	const char *base = volume->foreign_volume.base_path;
	int			len;

	if (base == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("iceberg volume server option \"%s\" is required",
						DATALAKE_ICEBERG_VOLUME_BASE_PATH)));

	len = strlen(base);
	while (len > 0 && base[len - 1] == '/')
		len--;

	initStringInfo(&buf);
	appendBinaryStringInfo(&buf, base, len);
	appendStringInfoChar(&buf, '/');
	appendStringInfoString(&buf, builtin_catalog_table_dir(relid, info));

	return buf.data;
}

char *
builtin_catalog_table_dir(Oid relid, const IcebergTableInfo *info)
{
	StringInfoData buf;

	initStringInfo(&buf);
	append_path_segment(&buf, info->opts->namespace);
	appendStringInfoChar(&buf, '/');
	append_path_segment(&buf, info->opts->table);
	appendStringInfo(&buf, "_%u", relid);

	return buf.data;
}

/*
 * The request for a table reached by location: the volume's settings and
 * `userid`'s credentials for it, and the location itself under `key` --
 * "table_location" for a table not yet created, "metadata_location" for a
 * version.  Everything is copied into the current memory context, so the
 * result outlives `info`.
 */
static void
builtin_location_ctx(const IcebergTableInfo *info,
					 const IcebergVolumeOptions *volume, Oid userid,
					 const char *key, const char *location, MetaCtx *ctx)
{
	MetaKv	   *props;
	MetaKv	   *credentials;
	int			n_credentials = 0;
	int			n = 0;
	int			i;

	props = palloc0(sizeof(MetaKv) * 4);
	if (volume->volume_server.endpoint != NULL)
	{
		props[n].key = pstrdup(DATALAKE_ICEBERG_VOLUME_ENDPOINT);
		props[n++].value = pstrdup(volume->volume_server.endpoint);
	}
	if (volume->volume_server.region != NULL)
	{
		props[n].key = pstrdup(DATALAKE_ICEBERG_VOLUME_REGION);
		props[n++].value = pstrdup(volume->volume_server.region);
	}
	if (volume->volume_server.path_style_access_set)
	{
		props[n].key = pstrdup(DATALAKE_ICEBERG_VOLUME_PATH_STYLE_ACCESS);
		props[n++].value =
			pstrdup(volume->volume_server.path_style_access ? "true" : "false");
	}
	props[n].key = pstrdup(key);
	props[n++].value = pstrdup(location);

	/* The user mapping is optional; without one the volume is reached as is. */
	credentials = pg_iceberg_resolve_credentials(info->volume_srvid, userid,
												 &n_credentials);
	for (i = 0; i < n_credentials; i++)
	{
		credentials[i].key = pstrdup(credentials[i].key);
		credentials[i].value = pstrdup(credentials[i].value);
	}

	memset(ctx, 0, sizeof(*ctx));
	ctx->catalog_name = pstrdup(info->catalog_name);
	ctx->namespace_name = pstrdup(info->opts->namespace);
	ctx->table_name = pstrdup(info->opts->table);
	ctx->catalog_props = props;
	ctx->n_catalog_props = n;
	ctx->credential_props = credentials;
	ctx->n_credential_props = n_credentials;
}

static IcebergVolumeOptions *
builtin_volume(const IcebergTableInfo *info)
{
	return get_iceberg_volume_options(GetForeignServer(info->volume_srvid));
}

void
builtin_catalog_version_ctx(const IcebergTableInfo *info, Oid userid,
							const char *metadata_location, MetaCtx *ctx)
{
	builtin_location_ctx(info, builtin_volume(info), userid,
						 "metadata_location", metadata_location, ctx);
}

void
builtin_catalog_create(Oid relid, const IcebergTableInfo *info,
					   const char *schema_json, const char *partition_spec_json)
{
	IcebergVolumeOptions *volume;
	MetaCtx		ctx;
	MetaTableDef def = {.schema_json = schema_json,
	.partition_spec_json = partition_spec_json};
	MetaTable  *table = NULL;
	DlErrCode	rc;
	Relation	rel;
	Datum		values[Natts_builtin_head];
	bool		nulls[Natts_builtin_head] = {false};
	HeapTuple	tuple;

	require_coordinator("creating a Builtin iceberg table");

	/*
	 * Refused before the engine writes anything.  On a file:// volume nothing
	 * creates the directories a table's files go in, nothing makes the files
	 * durable before the table's pointer moves to them, and a path that needs
	 * escaping is not read back from where it was written.  The volume stays
	 * usable for everything else that reaches it.
	 */
	if (strcmp(info->volume_location.scheme, "file") == 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("iceberg: a Builtin catalog table on a file:// volume is not supported yet"),
				 errdetail("Volume \"%s\" is a local directory.",
						   info->volume_server_name),
				 errhint("Use a volume on S3.")));

	volume = builtin_volume(info);
	builtin_location_ctx(info, volume, GetUserId(), "table_location",
						 builtin_table_location(relid, info, volume), &ctx);

	rc = meta_engine_create_table(get_meta_engine(), &ctx, &def, &table);
	if (rc != DL_OK)
		dl_error_report(ERROR, rc, "create_table");

	if (table == NULL ||
		table->metadata_location == NULL || table->table_uuid == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("iceberg: the metadata engine created \"%s.%s\" without "
						"saying which version it wrote",
						info->opts->namespace, info->opts->table)));

	/*
	 * From here the version exists and only this row makes it the table's.
	 * Should the transaction roll back, the row goes with it and what the
	 * engine wrote is left unreferenced in a directory no later table will use.
	 */
	rel = table_open(builtin_head_relation(BUILTIN_HEAD_TABLE, false),
					 RowExclusiveLock);

	values[Anum_builtin_head_relid - 1] = ObjectIdGetDatum(relid);
	values[Anum_builtin_head_table_uuid - 1] =
		CStringGetTextDatum(table->table_uuid);
	values[Anum_builtin_head_metadata_location - 1] =
		CStringGetTextDatum(table->metadata_location);
	values[Anum_builtin_head_database_oid - 1] = ObjectIdGetDatum(MyDatabaseId);

	tuple = heap_form_tuple(RelationGetDescr(rel), values, nulls);
	CatalogTupleInsert(rel, tuple);
	heap_freetuple(tuple);

	table_close(rel, NoLock);
	CommandCounterIncrement();
}

bool
builtin_catalog_forget(Oid relid, BuiltinHead *removed)
{
	Oid			heapoid;
	Oid			indexoid;
	Relation	rel;
	HeapTuple	tuple;

	if (!IS_QUERY_DISPATCHER())
		return false;

	/*
	 * Missing-ok: DROP EXTENSION removes this table along with the lake tables,
	 * in whatever order the dependencies allow, and once it is gone there is
	 * nothing left to forget.
	 */
	heapoid = builtin_head_relation(BUILTIN_HEAD_TABLE, true);
	indexoid = builtin_head_relation(BUILTIN_HEAD_INDEX, true);
	if (!OidIsValid(heapoid) || !OidIsValid(indexoid))
		return false;

	/*
	 * A row another database created goes too: the relation it was copied
	 * with is going, and the purge, if any, leaves the files alone.
	 */
	rel = table_open(heapoid, RowExclusiveLock);
	tuple = builtin_head_fetch_any(rel, indexoid, relid, NULL);
	if (!HeapTupleIsValid(tuple))
	{
		table_close(rel, RowExclusiveLock);
		return false;
	}

	if (removed != NULL)
		builtin_head_copy(rel, tuple, removed);
	CatalogTupleDelete(rel, &tuple->t_self);
	heap_freetuple(tuple);

	table_close(rel, NoLock);
	CommandCounterIncrement();
	return true;
}

static bool
builtin_catalog_head_with_snapshot(Oid relid, Snapshot snapshot, BuiltinHead *out)
{
	Relation	rel;
	HeapTuple	tuple;

	require_coordinator("reading a Builtin iceberg table's version");

	rel = table_open(builtin_head_relation(BUILTIN_HEAD_TABLE, false),
					 AccessShareLock);
	tuple = builtin_head_fetch(rel,
							   builtin_head_relation(BUILTIN_HEAD_INDEX, false),
							   relid, snapshot);
	if (HeapTupleIsValid(tuple))
	{
		builtin_head_copy(rel, tuple, out);
		heap_freetuple(tuple);
	}
	table_close(rel, AccessShareLock);

	return HeapTupleIsValid(tuple);
}

bool
builtin_catalog_head(Oid relid, BuiltinHead *out)
{
	return builtin_catalog_head_with_snapshot(relid, NULL, out);
}

bool
builtin_catalog_head_mvcc(Oid relid, BuiltinHead *out)
{
	return builtin_catalog_head_with_snapshot(relid,
											  ActiveSnapshotSet() ? GetActiveSnapshot() : NULL,
											  out);
}

static void
builtin_conflict(Oid relid)
{
	ereport(ERROR,
			(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
			 errmsg("iceberg table \"%s\" was changed by a concurrent transaction",
					get_rel_name(relid)),
			 errdetail("The version this change was made against is no longer "
					   "the table's current one, so nothing was applied.")));
}

/*
 * The current version is not the one the transaction's snapshot sees, and
 * the transaction reads as of that snapshot to its end: changing the rows of
 * the current version would change rows it never saw.
 */
static void
builtin_snapshot_conflict(Oid relid)
{
	ereport(ERROR,
			(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
			 errmsg("iceberg table \"%s\" was changed by a concurrent transaction",
					get_rel_name(relid)),
			 errdetail("The table's current version was committed after this "
					   "transaction's snapshot was taken, so nothing was changed.")));
}

/*
 * Open iceberg_builtin_head, fetch `relid`'s row, and lock it exclusively.
 * Caller owns the returned Relation (open with RowExclusiveLock) and HeapTuple.
 */
static TM_Result
builtin_head_fetch_and_lock(Oid relid, Relation *rel_out, HeapTuple *tuple_out)
{
	Relation	rel;
	HeapTuple	tuple;
	HeapTupleData locked;
	Buffer		buffer;
	TM_FailureData tmfd;
	TM_Result	result;

	rel = table_open(builtin_head_relation(BUILTIN_HEAD_TABLE, false),
					 RowExclusiveLock);
	tuple = builtin_head_fetch(rel,
							   builtin_head_relation(BUILTIN_HEAD_INDEX, false),
							   relid, NULL);
	if (!HeapTupleIsValid(tuple))
	{
		table_close(rel, RowExclusiveLock);
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("\"%s\" is not a Builtin iceberg table",
						get_rel_name(relid))));
	}

	locked.t_self = tuple->t_self;
	result = heap_lock_tuple(rel, &locked, GetCurrentCommandId(true),
							 LockTupleExclusive, LockWaitBlock, false,
							 &buffer, &tmfd);
	ReleaseBuffer(buffer);

	*rel_out = rel;
	*tuple_out = tuple;
	return result;
}

/*
 * Whether the active snapshot sees `current`, the row's current version.  A
 * version committed after the snapshot was taken is a newer tuple of the row
 * than the one the snapshot sees, if it sees one at all.
 */
static bool
builtin_head_seen(Relation rel, Oid relid, HeapTuple current)
{
	Snapshot	snapshot = ActiveSnapshotSet() ? GetActiveSnapshot() :
		GetTransactionSnapshot();
	HeapTuple	seen;
	bool		same;

	seen = builtin_head_fetch(rel,
							  builtin_head_relation(BUILTIN_HEAD_INDEX, false),
							  relid, snapshot);
	same = HeapTupleIsValid(seen) &&
		ItemPointerEquals(&seen->t_self, &current->t_self);
	if (HeapTupleIsValid(seen))
		heap_freetuple(seen);
	return same;
}

void
builtin_catalog_swap(Oid relid, const char *base, const char *next)
{
	Relation	rel;
	HeapTuple	tuple;
	TM_Result	result;
	char	   *current;
	Datum		values[Natts_builtin_head];
	bool		nulls[Natts_builtin_head] = {false};
	bool		replace[Natts_builtin_head] = {false};
	HeapTuple	updated;

	require_coordinator("moving a Builtin iceberg table's version");

	/*
	 * Lock the row before comparing.  A writer that holds it makes this one
	 * wait; once it commits, the row read above is no longer the current one
	 * and the lock says so, and once it rolls back the row is still current
	 * and the comparison below decides.
	 */
	result = builtin_head_fetch_and_lock(relid, &rel, &tuple);
	switch (result)
	{
		case TM_Ok:
			break;
		case TM_Updated:
		case TM_Deleted:
			builtin_conflict(relid);
			break;
		default:
			elog(ERROR, "datalake_fdw: unexpected result %d locking the version of \"%s\"",
				 (int) result, get_rel_name(relid));
	}

	current = builtin_head_text(rel, tuple, Anum_builtin_head_metadata_location);
	if (strcmp(current, base) != 0)
		builtin_conflict(relid);

	values[Anum_builtin_head_metadata_location - 1] = CStringGetTextDatum(next);
	replace[Anum_builtin_head_metadata_location - 1] = true;
	updated = heap_modify_tuple(tuple, RelationGetDescr(rel),
								values, nulls, replace);
	CatalogTupleUpdate(rel, &tuple->t_self, updated);

	heap_freetuple(updated);
	heap_freetuple(tuple);
	table_close(rel, NoLock);
	CommandCounterIncrement();
}

void
builtin_catalog_lock_head(Oid relid, bool as_of_snapshot, BuiltinHead *out)
{
	require_coordinator("locking a Builtin iceberg table's version");

	for (;;)
	{
		Relation	rel;
		HeapTuple	tuple;
		TM_Result	result = builtin_head_fetch_and_lock(relid, &rel, &tuple);

		switch (result)
		{
			case TM_Ok:
				/* The row read is the current one, and now ours. */
				if (as_of_snapshot && !builtin_head_seen(rel, relid, tuple))
					builtin_snapshot_conflict(relid);
				builtin_head_copy(rel, tuple, out);
				heap_freetuple(tuple);
				table_close(rel, NoLock);
				return;
			case TM_Updated:

				/*
				 * Someone moved the pointer and committed while this waited.
				 * What they committed is newer than any snapshot taken before
				 * the wait; without one to keep to, read it again, as of now.
				 */
				if (as_of_snapshot)
					builtin_snapshot_conflict(relid);
				heap_freetuple(tuple);
				table_close(rel, NoLock);
				InvalidateCatalogSnapshot();
				CHECK_FOR_INTERRUPTS();
				continue;
			case TM_Deleted:
				ereport(ERROR,
						(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
						 errmsg("iceberg table \"%s\" was dropped by a concurrent transaction",
								get_rel_name(relid))));
				break;
			default:
				elog(ERROR, "datalake_fdw: unexpected result %d locking the version of \"%s\"",
					 (int) result, get_rel_name(relid));
		}
	}
}

static void
copy_volume_location(const DatalakeLocation *src, DatalakeLocation *dst)
{
	memset(dst, 0, sizeof(*dst));
	dst->abi_version = src->abi_version;
	dst->scheme = src->scheme ? pstrdup(src->scheme) : NULL;
	dst->authority = src->authority ? pstrdup(src->authority) : NULL;
	dst->path_prefix = src->path_prefix ? pstrdup(src->path_prefix) : NULL;
	dst->endpoint = src->endpoint ? pstrdup(src->endpoint) : NULL;
	dst->region = src->region ? pstrdup(src->region) : NULL;
}

void
builtin_catalog_purge_at_commit(const IcebergTableInfo *info,
								const BuiltinHead *head,
								Oid owner_userid,
								List *extra_paths)
{
	MemoryContext oldcontext;
	IcebergVolumeOptions *volume;
	PendingPurge *purge;

	/* The files of a table another database created are that database's. */
	if (head->database_oid != MyDatabaseId)
	{
		ereport(NOTICE,
				(errmsg("iceberg: the files of table \"%s.%s\" are left to the database it was created in",
						info->opts->namespace, info->opts->table)));
		return;
	}

	volume = builtin_volume(info);
	oldcontext = MemoryContextSwitchTo(TopTransactionContext);

	purge = palloc0(sizeof(PendingPurge));
	purge->nest_level = GetCurrentTransactionNestLevel();
	builtin_location_ctx(info, volume, owner_userid,
						 "metadata_location", head->metadata_location,
						 &purge->ctx);
	if (extra_paths != NIL)
	{
		const char *base = volume->foreign_volume.base_path;
		size_t		baselen = base != NULL ? strlen(base) : 0;
		ListCell   *lc;

		while (baselen > 0 && base[baselen - 1] == '/')
			baselen--;
		copy_volume_location(&info->volume_location, &purge->volume_location);
		purge->extra_paths = palloc(list_length(extra_paths) * sizeof(char *));
		foreach(lc, extra_paths)
		{
			const char *uri = strVal(lfirst(lc));

			if (baselen > 0 && strncmp(uri, base, baselen) == 0 && uri[baselen] == '/')
				purge->extra_paths[purge->n_extra_paths++] = pstrdup(uri + baselen + 1);
		}
	}
	purge->next = pending_purges;
	pending_purges = purge;

	MemoryContextSwitchTo(oldcontext);
}

/*
 * Runs after the commit, when nothing can be rolled back any more, so nothing
 * may raise.  CommitTransaction() already holds interrupts; if an ERROR is
 * raised inside the PG_TRY block, errfinish() resets InterruptHoldoffCount to
 * 0, so save and restore it in PG_CATCH to avoid PANIC in CommitTransaction()'s
 * RESUME_INTERRUPTS().
 */
static void
builtin_purge(PendingPurge *purge)
{
	MemoryContext context = CurrentMemoryContext;
	uint32		saved_holdoff = InterruptHoldoffCount;
	DatalakeFileSystem fs = NULL;

	PG_TRY();
	{
		DlErrCode	rc;

		rc = meta_engine_drop_table(get_meta_engine(), &purge->ctx, true);
		if (rc != DL_OK)
			dl_error_report(WARNING, rc, "purge after DROP");

		if (purge->n_extra_paths > 0)
		{
			rc = datalake_fs_open(&purge->volume_location,
								  purge->ctx.credential_props,
								  purge->ctx.n_credential_props,
								  &fs);
			if (rc != DL_OK)
				dl_error_report(WARNING, rc, "open storage for purge");
			else
			{
				int			i;

				for (i = 0; i < purge->n_extra_paths; i++)
				{
					rc = datalake_file_delete(fs, purge->extra_paths[i]);
					if (rc != DL_OK && rc != DL_ERR_NOT_FOUND)
						dl_error_report(WARNING, rc, "delete uncommitted file after DROP");
				}
				datalake_fs_close(&fs);
			}
		}
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(context);
		edata = CopyErrorData();
		FlushErrorState();
		InterruptHoldoffCount = saved_holdoff;
		datalake_fs_close(&fs);
		ereport(WARNING,
				(errmsg("iceberg: the data of dropped table \"%s.%s\" was not purged",
						purge->ctx.namespace_name, purge->ctx.table_name),
				 errdetail("%s", edata->message)));
		FreeErrorData(edata);
	}
	PG_END_TRY();
}

static void
builtin_xact_callback(XactEvent event, void *arg)
{
	PendingPurge *purges = pending_purges;

	switch (event)
	{
		case XACT_EVENT_COMMIT:
			pending_purges = NULL;
			for (; purges != NULL; purges = purges->next)
				builtin_purge(purges);
			break;
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PARALLEL_ABORT:
		case XACT_EVENT_PREPARE:
			/* Freed with TopTransactionContext. */
			pending_purges = NULL;
			break;
		default:
			break;
	}
}

static void
builtin_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
						 SubTransactionId parentSubid, void *arg)
{
	int			level = GetCurrentTransactionNestLevel();
	PendingPurge **link = &pending_purges;

	while (*link != NULL)
	{
		PendingPurge *purge = *link;

		if (purge->nest_level >= level)
		{
			if (event == SUBXACT_EVENT_ABORT_SUB)
			{
				/* The DROP that asked for it never happened. */
				*link = purge->next;
				continue;
			}
			if (event == SUBXACT_EVENT_COMMIT_SUB)
				purge->nest_level = level - 1;
		}
		link = &purge->next;
	}
}

void
builtin_catalog_init(void)
{
	RegisterXactCallback(builtin_xact_callback, NULL);
	RegisterSubXactCallback(builtin_subxact_callback, NULL);
}

/*
 * iceberg_builtin_heads() -- every Builtin table's current version.
 *
 * The rows are on the coordinator alone, so this is declared EXECUTE ON
 * COORDINATOR; it is also how another engine finds the metadata file to open
 * a table by path.
 */
Datum
iceberg_builtin_heads(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	Relation	rel;
	SysScanDesc scan;
	HeapTuple	tuple;

	require_coordinator("iceberg_builtin_heads()");
	InitMaterializedSRF(fcinfo, 0);

	rel = table_open(builtin_head_relation(BUILTIN_HEAD_TABLE, false),
					 AccessShareLock);
	scan = systable_beginscan(rel, InvalidOid, false, NULL, 0, NULL);
	while (HeapTupleIsValid(tuple = systable_getnext(scan)))
	{
		Datum		values[Natts_builtin_head];
		bool		nulls[Natts_builtin_head];

		/* The result has the first three columns; database_oid is not shown. */
		heap_deform_tuple(tuple, RelationGetDescr(rel), values, nulls);
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	return (Datum) 0;
}
