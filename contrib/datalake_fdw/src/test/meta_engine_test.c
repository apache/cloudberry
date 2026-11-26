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
 * meta_engine_test.c
 *	  The metadata engines, reachable from SQL.
 *
 * The engine conformance suite runs the same scenarios against every engine,
 * and one cluster registers only one of them.  So these functions call an
 * engine's vtable directly, through the same dispatch wrappers the access
 * method uses, whichever engine the cluster registered.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/test/meta_engine_test.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "catalog/pg_type.h"
#include "commands/explain.h"
#include "utils/array.h"
#include "utils/builtins.h"

#include "common/dl_err.h"
#include "common/dl_option_util.h"
#include "meta/engine_agent/agent_engine.h"
#include "meta/engine_builtin/builtin_catalog.h"
#include "meta/engine_stub/stub_engine.h"
#include "meta/iceberg_meta_engine.h"

PG_FUNCTION_INFO_V1(datalake_meta_call);
PG_FUNCTION_INFO_V1(datalake_agent_rpc_calls);
PG_FUNCTION_INFO_V1(datalake_agent_rpc_explain);
PG_FUNCTION_INFO_V1(datalake_agent_channels);
PG_FUNCTION_INFO_V1(datalake_builtin_swap);

static const IcebergMetaEngine *
engine_by_name(const char *name)
{
	if (strcmp(name, "stub") == 0)
		return StubMetaEngine();
	if (strcmp(name, "agent") == 0)
		return AgentMetaEngine();
	if (strcmp(name, "registered") == 0)
		return get_meta_engine();
	ereport(ERROR,
			(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
			 errmsg("unknown metadata engine \"%s\"", name),
			 errhint("Use \"stub\", \"agent\" or \"registered\".")));
	return NULL;				/* keep compiler quiet */
}

/* The code's own name, so that an expected file does not depend on wording. */
static const char *
code_name(DlErrCode code)
{
	switch (code)
	{
		case DL_OK:
			return "OK";
		case DL_ERR_NOT_SUPPORTED:
			return "NOT_SUPPORTED";
		case DL_ERR_INVALID_OPTION:
			return "INVALID_OPTION";
		case DL_ERR_NOT_FOUND:
			return "NOT_FOUND";
		case DL_ERR_ALREADY_EXISTS:
			return "ALREADY_EXISTS";
		case DL_ERR_IO:
			return "IO";
		case DL_ERR_INTERNAL:
			return "INTERNAL";
		case DL_ERR_OUT_OF_MEMORY:
			return "OUT_OF_MEMORY";
		case DL_ERR_CONFLICT:
			return "CONFLICT";
	}
	return "UNKNOWN";
}

static MetaKv *
options_kv(ArrayType *array, int *n)
{
	Datum	   *values;
	bool	   *nulls;
	MetaKv	   *kv;
	int			i;

	deconstruct_array(array, TEXTOID, -1, false, TYPALIGN_INT,
					  &values, &nulls, n);
	kv = palloc0(sizeof(MetaKv) * (*n + 1));
	for (i = 0; i < *n; i++)
	{
		char	   *equal;

		if (nulls[i])
			ereport(ERROR,
					(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
					 errmsg("a catalog option cannot be null")));
		kv[i].key = TextDatumGetCString(values[i]);
		equal = strchr(kv[i].key, '=');
		if (equal == NULL || equal == kv[i].key)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("a catalog option must have the form key=value")));
		*equal = '\0';
		kv[i].value = equal + 1;
	}
	return kv;
}

/*
 * The options a test passes, split the way the access method splits them:
 * credentials apart from the rest, as the contract wants them sent.
 */
static void
split_options(MetaKv *all, int n, MetaCtx *ctx)
{
	MetaKv	   *props = palloc0(sizeof(MetaKv) * (n + 1));
	MetaKv	   *credentials = palloc0(sizeof(MetaKv) * (n + 1));
	int			i;

	for (i = 0; i < n; i++)
	{
		if (dl_is_credential_option(all[i].key))
			credentials[ctx->n_credential_props++] = all[i];
		else
			props[ctx->n_catalog_props++] = all[i];
	}
	ctx->catalog_props = props;
	ctx->credential_props = credentials;
}

/*
 * datalake_meta_call(engine, op, catalog, namespace, table, purge, options,
 *					  report)
 *
 * Runs one lifecycle method -- create, drop, exists or load -- or plans a
 * scan of the version the metadata_location option names ("plan"), and
 * answers with what came back, in words that do not depend on which engine
 * answered: "OK" and what was returned, or the code's name and whether the
 * engine recorded why.  With report set, a failure is raised the way the
 * access method raises it instead, so the user-facing message can be checked
 * too.
 */
Datum
datalake_meta_call(PG_FUNCTION_ARGS)
{
	const IcebergMetaEngine *engine;
	char	   *op;
	MetaCtx		ctx = {0};
	bool		purge;
	bool		report;
	DlErrCode	rc;
	StringInfoData result;
	int			i;

	for (i = 0; i < 5; i++)
		if (PG_ARGISNULL(i))
			ereport(ERROR,
					(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
					 errmsg("engine, operation, catalog, namespace and table are required")));

	engine = engine_by_name(text_to_cstring(PG_GETARG_TEXT_PP(0)));
	op = text_to_cstring(PG_GETARG_TEXT_PP(1));
	ctx.catalog_name = text_to_cstring(PG_GETARG_TEXT_PP(2));
	ctx.namespace_name = text_to_cstring(PG_GETARG_TEXT_PP(3));
	ctx.table_name = text_to_cstring(PG_GETARG_TEXT_PP(4));
	purge = !PG_ARGISNULL(5) && PG_GETARG_BOOL(5);
	if (!PG_ARGISNULL(6))
	{
		int			n;
		MetaKv	   *all = options_kv(PG_GETARG_ARRAYTYPE_P(6), &n);

		split_options(all, n, &ctx);
	}
	report = !PG_ARGISNULL(7) && PG_GETARG_BOOL(7);

	initStringInfo(&result);

	if (strcmp(op, "create") == 0)
	{
		MetaTableDef def = {.schema_json = ""};
		MetaTable  *table = NULL;

		rc = meta_engine_create_table(engine, &ctx, &def, &table);
		if (rc == DL_OK)
			appendStringInfo(&result, "OK: location %s",
							 table != NULL && table->metadata_location != NULL ?
							 "set" : "unset");
	}
	else if (strcmp(op, "drop") == 0)
	{
		rc = meta_engine_drop_table(engine, &ctx, purge);
		if (rc == DL_OK)
			appendStringInfoString(&result, "OK");
	}
	else if (strcmp(op, "exists") == 0)
	{
		bool		exists = false;

		rc = meta_engine_table_exists(engine, &ctx, &exists);
		if (rc == DL_OK)
			appendStringInfo(&result, "OK: %s", exists ? "exists" : "absent");
	}
	else if (strcmp(op, "load") == 0)
	{
		MetaTable  *table = NULL;

		rc = meta_engine_load_table(engine, &ctx, &table);
		if (rc == DL_OK)
			appendStringInfo(&result, "OK: location %s, uuid %s",
							 table != NULL && table->metadata_location != NULL ?
							 "set" : "unset",
							 table != NULL && table->table_uuid != NULL ?
							 "set" : "unset");
	}
	else if (strcmp(op, "plan") == 0)
	{
		const char *location = NULL;
		MetaFragmentIter *iter = NULL;
		int			nfragments = 0;

		for (i = 0; i < ctx.n_catalog_props; i++)
		{
			if (strcmp(ctx.catalog_props[i].key, "metadata_location") == 0)
				location = ctx.catalog_props[i].value;
		}
		rc = meta_engine_get_fragment(engine, &ctx, location, &iter);
		while (rc == DL_OK)
		{
			MetaFragmentBatch *batch = NULL;

			rc = meta_engine_fragment_iter_next_batch(engine, iter, &batch);
			if (rc != DL_OK || batch == NULL)
				break;
			nfragments += batch->nfragments;
		}
		meta_engine_fragment_iter_close(engine, iter);
		if (rc == DL_OK)
			appendStringInfo(&result, "OK: %d fragments", nfragments);
	}
	else
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("unknown operation \"%s\"", op),
				 errhint("Use \"create\", \"drop\", \"exists\", \"load\" or \"plan\".")));

	if (rc != DL_OK)
	{
		const DlErrorDetail *detail = dl_error_get();

		if (report)
			dl_error_report(ERROR, rc, op);

		appendStringInfo(&result, "%s%s", code_name(rc),
						 detail->code == rc && detail->message[0] != '\0' ?
						 " with detail" : " without detail");
		dl_error_reset();
	}

	PG_RETURN_TEXT_P(cstring_to_text(result.data));
}

/* How many RPCs this backend has started. */
Datum
datalake_agent_rpc_calls(PG_FUNCTION_ARGS)
{
	AgentRpcUsage usage;

	agent_rpc_usage(&usage);
	PG_RETURN_INT64((int64) usage.calls);
}

/*
 * What a scan node's EXPLAIN ANALYZE would add for the RPCs made since the
 * given count, as text and without the timing, which no expected file can
 * hold.
 */
Datum
datalake_agent_rpc_explain(PG_FUNCTION_ARGS)
{
	ExplainState *es = NewExplainState();
	AgentRpcUsage since;

	agent_rpc_usage(&since);
	since.calls = (uint64) PG_GETARG_INT64(0);
	es->analyze = true;
	es->timing = false;
	es->format = EXPLAIN_FORMAT_TEXT;
	agent_rpc_explain(es, &since);

	PG_RETURN_TEXT_P(cstring_to_text(es->str->data));
}

/* How many channels to an agent this backend holds open. */
Datum
datalake_agent_channels(PG_FUNCTION_ARGS)
{
	PG_RETURN_INT32(agent_channel_count());
}

/*
 * datalake_builtin_swap(table, base, next) -- move a Builtin table's HEAD from
 * base to next, the way a write's commit will.  Nothing is staged and no file
 * is checked: this exercises the pointer and its locking, not the versions.
 */
Datum
datalake_builtin_swap(PG_FUNCTION_ARGS)
{
	builtin_catalog_swap(PG_GETARG_OID(0),
						 text_to_cstring(PG_GETARG_TEXT_PP(1)),
						 text_to_cstring(PG_GETARG_TEXT_PP(2)));
	PG_RETURN_VOID();
}
