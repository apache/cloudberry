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
 * stub_engine.c
 *	  A metadata engine that reports what it would have done.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/meta/engine_stub/stub_engine.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "meta/engine_stub/stub_engine.h"
#include "meta/engine_stub/stub_location.h"
#include "meta/iceberg_meta_engine.h"

/* The value of a request option, or NULL. */
static const char *
stub_option(const MetaCtx *ctx, const char *key)
{
	int			i;

	for (i = 0; i < ctx->n_catalog_props; i++)
	{
		if (strcmp(ctx->catalog_props[i].key, key) == 0)
			return ctx->catalog_props[i].value;
	}
	return NULL;
}

/*
 * The stub answers only for a table it created, which is one whose location
 * carries its mark.  Any other location belongs to a real table that a
 * cluster started with the stub in the agent's place has met, and answering
 * for it -- a purge that removes nothing, a scan that finds no rows -- would
 * be a wrong answer given as a right one.
 */
static DlErrCode
stub_refuse_real_table(const MetaCtx *ctx, const char *operation,
					   const char *location)
{
	if (location == NULL || stub_engine_location(location))
		return DL_OK;
	dl_error_set(DL_ERR_NOT_SUPPORTED, operation, "StubEngine",
				 psprintf("the stub engine, which datalake_fdw.meta_engine_for_testing "
						  "registers in place of the agent, answers only for tables "
						  "it created, and \"%s.%s\" was not one of them",
						  ctx->namespace_name, ctx->table_name));
	return DL_ERR_NOT_SUPPORTED;
}

/*
 * A table named by location -- what the Builtin catalog sends -- is answered
 * the way the agent answers it: with the first version, in the table's
 * metadata directory, which the caller then holds the pointer to.  The
 * version carries the stub's mark, so that the table is never mistaken for
 * one the agent wrote.  A table named by name is answered with nothing, there
 * being no catalog to keep it.
 */
static DlErrCode
stub_create_table(const MetaCtx *ctx, const MetaTableDef *def, MetaTable **out)
{
	const char *table_location = stub_option(ctx, "table_location");

	ereport(NOTICE,
			(errmsg("stub engine: created iceberg table \"%s.%s\" in catalog \"%s\"%s",
					ctx->namespace_name, ctx->table_name, ctx->catalog_name,
					table_location != NULL ? ", at its table location" : "")));
	*out = NULL;
	if (table_location != NULL)
	{
		*out = palloc0(sizeof(MetaTable));
		(*out)->metadata_location =
			psprintf(STUB_ENGINE_LOCATION_MARK "%s/metadata/00000-stub.metadata.json",
					 table_location);
		(*out)->table_uuid = pstrdup("00000000-0000-0000-0000-000000000000");
		(*out)->snapshot_id = META_NO_SNAPSHOT;
	}
	return DL_OK;
}

static DlErrCode
stub_drop_table(const MetaCtx *ctx, bool purge)
{
	DlErrCode	rc;

	rc = stub_refuse_real_table(ctx, "drop_table",
								stub_option(ctx, "metadata_location"));
	if (rc != DL_OK)
		return rc;

	/*
	 * Report whether the data would have gone with it, so that a regression can
	 * see which of the two things a DROP asked for.
	 */
	ereport(NOTICE,
			(errmsg("stub engine: dropped iceberg table \"%s.%s\" from catalog \"%s\"%s%s",
					ctx->namespace_name, ctx->table_name, ctx->catalog_name,
					stub_option(ctx, "metadata_location") != NULL ?
					", by its metadata location" : "",
					purge ? ", purging data" : ", keeping data")));
	return DL_OK;
}

static DlErrCode
stub_table_exists(const MetaCtx *ctx, bool *exists)
{

	/* The stub has no remote catalog. */
	*exists = false;
	return DL_OK;
}

/*
 * Nothing to load in the skeleton; the method remains a member of the lifecycle
 * family, so it exists and refuses.
 *
 * It refuses the way a real engine has to: the code says what kind of failure it
 * is, and everything specific to this failure -- which table, which operation,
 * what the implementation calls it -- is recorded for the reporting layer.  A
 * remote engine records the message and stack it received here instead.
 */
static DlErrCode
stub_load_table(const MetaCtx *ctx, MetaTable **out)
{
	dl_error_set(DL_ERR_NOT_SUPPORTED, "load_table", "StubEngine",
				 psprintf("the stub engine holds no metadata for \"%s.%s\"",
						  ctx->namespace_name, ctx->table_name));
	return DL_ERR_NOT_SUPPORTED;
}

/*
 * Every version the stub hands out is the first, which has no snapshot, so a
 * scan of it plans no files.  It cannot append: there is nothing to stage
 * into.
 */
struct MetaFragmentIter
{
	int			unused;
};

static DlErrCode
stub_get_fragment(const MetaCtx *ctx, const char *metadata_location,
				  const MetaFilterExpr *filter, uint32_t batch_hint,
				  MetaFragmentIter **out)
{
	DlErrCode	rc;

	*out = NULL;
	rc = stub_refuse_real_table(ctx, "get_fragment", metadata_location);
	if (rc != DL_OK)
		return rc;
	*out = palloc0(sizeof(MetaFragmentIter));
	return DL_OK;
}

static DlErrCode
stub_fragment_iter_next_batch(MetaFragmentIter *iter, MetaFragmentBatch **out)
{
	*out = NULL;
	return DL_OK;
}

static void
stub_fragment_iter_close(MetaFragmentIter *iter)
{
}

static const IcebergMetaEngine stub_engine =
{
	.abi_version = DL_META_ENGINE_ABI_VERSION,
	.struct_size = sizeof(IcebergMetaEngine),
	.capabilities = DL_CAP_TABLE_LIFECYCLE | DL_CAP_GET_FRAGMENT,
	.name = "stub",
	.load_table = stub_load_table,
	.create_table = stub_create_table,
	.drop_table = stub_drop_table,
	.table_exists = stub_table_exists,
	.get_fragment = stub_get_fragment,
	.fragment_iter_next_batch = stub_fragment_iter_next_batch,
	.fragment_iter_close = stub_fragment_iter_close
};

const IcebergMetaEngine *
StubMetaEngine(void)
{
	return &stub_engine;
}

DlErrCode
RegisterStubMetaEngine(void)
{
	return RegisterMetaEngine(&stub_engine);
}
