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
 * agent_engine.c
 *	  The metadata engine that reaches the datalake agent over gRPC.
 *
 * This is the PostgreSQL half of the engine: it reads the settings, turns a
 * MetaCtx into what the gRPC client needs, marks the backend as waiting while
 * a call is in flight, counts the calls, and hands a cancel back to
 * PostgreSQL once the C++ half has unwound.  The other half is agent_rpc.cpp,
 * behind the plain C boundary in agent_rpc.h.
 *
 * Carries the table lifecycle, append, update, and get_fragment families.
 * Remaining families (statistics, rewrite, alter, truncate) are left out of
 * capabilities so central dispatch refuses them with DL_ERR_NOT_SUPPORTED.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/meta/engine_agent/agent_engine.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include <sys/stat.h>

#include "commands/explain.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "portability/instr_time.h"
#include "storage/fd.h"
#include "utils/guc.h"
#include "utils/wait_event.h"

#include "meta/engine_agent/agent_engine.h"
#include "meta/engine_agent/agent_rpc.h"

/*
 * Where the agent listens.  A unix:// address is a socket on this host, which
 * is the agent's default and needs nothing more: whoever can open the socket
 * can use it, and the socket's permissions are the access control.  Anything
 * else is host:port over TCP, which the agent accepts only with TLS and a
 * bearer token, so the token file has to be set too.
 */
static char *agent_address;
static char *agent_token_file;
static char *agent_tls_ca_file;
static int	agent_timeout_ms;

static AgentRpcUsage usage;

void
agent_engine_define_gucs(void)
{
	/*
	 * Superuser-only: the address decides which process receives the catalog
	 * options of every lake table, and the files are read with the server's
	 * own permissions.
	 */
	DefineCustomStringVariable("datalake_fdw.agent_address",
							   "Address of the datalake agent.",
							   "unix:///path for a socket on this host, or "
							   "host:port for TCP with TLS and a bearer token.",
							   &agent_address,
							   "unix:///tmp/.s.cloudberry-datalake-agent",
							   PGC_SUSET,
							   0,
							   NULL,
							   NULL,
							   NULL);

	DefineCustomStringVariable("datalake_fdw.agent_token_file",
							   "File holding the bearer token for a datalake agent reached over TCP.",
							   "Its first line is the token.  It must not be "
							   "readable by group or others.",
							   &agent_token_file,
							   "",
							   PGC_SUSET,
							   0,
							   NULL,
							   NULL,
							   NULL);

	DefineCustomStringVariable("datalake_fdw.agent_tls_ca_file",
							   "PEM file of the certificate authorities a datalake agent reached over TCP is checked against.",
							   "Empty uses the system's.",
							   &agent_tls_ca_file,
							   "",
							   PGC_SUSET,
							   0,
							   NULL,
							   NULL,
							   NULL);

	/*
	 * Per RPC, so a statement that needs several waits at most this long for
	 * each.  Long enough for a catalog behind the agent to answer a commit,
	 * short enough that an agent that has stopped answering is reported rather
	 * than waited on indefinitely.
	 */
	DefineCustomIntVariable("datalake_fdw.agent_timeout",
							"How long to wait for each call to the datalake agent.",
							NULL,
							&agent_timeout_ms,
							30000,
							100,
							INT_MAX / 2,
							PGC_USERSET,
							GUC_UNIT_MS,
							NULL,
							NULL,
							NULL);
}

void
agent_rpc_usage(AgentRpcUsage *out)
{
	*out = usage;
}

void
agent_rpc_explain(ExplainState *es, const AgentRpcUsage *since)
{
	uint64		calls;
	uint64		elapsed_us;

	if (!es->analyze)
		return;

	calls = usage.calls - (since != NULL ? since->calls : 0);
	elapsed_us = usage.elapsed_us - (since != NULL ? since->elapsed_us : 0);

	ExplainPropertyInteger("Agent RPCs", NULL, (int64) calls, es);
	if (es->timing)
		ExplainPropertyFloat("Agent RPC Time", "ms",
							 (double) elapsed_us / 1000.0, 3, es);
}

#ifdef DL_HAVE_GRPC

/*
 * Polled by the gRPC client between waits.  It only reads flags, which is
 * all that is safe from there; acting on them is CHECK_FOR_INTERRUPTS()'s
 * job, once the C++ frames are gone.  An interrupt that is being held off
 * would not be serviced by that check, so it does not count: abandoning the
 * call would turn a deferred cancel into a failure.
 */
static bool
agent_cancel_requested(void)
{
	if (!InterruptPending || InterruptHoldoffCount != 0 || CritSectionCount != 0)
		return false;
	return ProcDiePending ||
		(QueryCancelPending && QueryCancelHoldoffCount == 0);
}

/*
 * The bearer token: the first line of the token file.
 *
 * A file that others can read is refused rather than used, the way libpq
 * refuses such a password file -- a token anyone on the host can read is not
 * a credential.  The token is registered as a secret before anything can
 * quote it.
 */
static DlErrCode
agent_read_token(const char *operation, char **token)
{
	struct stat st;
	FILE	   *file;
	char		line[4096];
	size_t		len;

	*token = NULL;
	if (agent_token_file == NULL || agent_token_file[0] == '\0')
	{
		dl_error_set(DL_ERR_INVALID_OPTION, operation, NULL,
					 "datalake_fdw.agent_address names a TCP address, which needs "
					 "datalake_fdw.agent_token_file to be set");
		return DL_ERR_INVALID_OPTION;
	}

	if (stat(agent_token_file, &st) != 0)
	{
		dl_error_set(DL_ERR_INVALID_OPTION, operation, NULL,
					 psprintf("could not stat token file \"%s\": %m",
							  agent_token_file));
		return DL_ERR_INVALID_OPTION;
	}
	if ((st.st_mode & (S_IRWXG | S_IRWXO)) != 0)
	{
		dl_error_set(DL_ERR_INVALID_OPTION, operation, NULL,
					 psprintf("token file \"%s\" is accessible to group or others; "
							  "its mode should be 0600 or less",
							  agent_token_file));
		return DL_ERR_INVALID_OPTION;
	}

	file = AllocateFile(agent_token_file, "r");
	if (file == NULL)
	{
		dl_error_set(DL_ERR_INVALID_OPTION, operation, NULL,
					 psprintf("could not open token file \"%s\": %m",
							  agent_token_file));
		return DL_ERR_INVALID_OPTION;
	}
	if (fgets(line, sizeof(line), file) == NULL)
		line[0] = '\0';
	FreeFile(file);

	len = strlen(line);
	while (len > 0 && (line[len - 1] == '\n' || line[len - 1] == '\r' ||
					   line[len - 1] == ' ' || line[len - 1] == '\t'))
		line[--len] = '\0';

	if (len == 0)
	{
		dl_error_set(DL_ERR_INVALID_OPTION, operation, NULL,
					 psprintf("token file \"%s\" holds no token", agent_token_file));
		return DL_ERR_INVALID_OPTION;
	}

	dl_error_add_secret(line);
	*token = pstrdup(line);
	explicit_bzero(line, sizeof(line));
	return DL_OK;
}

/* Fill in where the call goes, from the settings as they are now. */
static DlErrCode
agent_call_init(AgentCall *call, const char *operation)
{
	memset(call, 0, sizeof(*call));
	call->endpoint = agent_address;
	call->tls_ca_file = agent_tls_ca_file;
	call->timeout_ms = agent_timeout_ms;
	call->cancel_requested = agent_cancel_requested;

	if (agent_address == NULL || agent_address[0] == '\0')
	{
		dl_error_set(DL_ERR_INVALID_OPTION, operation, NULL,
					 "datalake_fdw.agent_address is not set");
		return DL_ERR_INVALID_OPTION;
	}
	if (strncmp(agent_address, "unix:", 5) != 0)
	{
		char	   *token;
		DlErrCode	rc = agent_read_token(operation, &token);

		if (rc != DL_OK)
			return rc;
		call->token = token;
	}
	return DL_OK;
}

/*
 * The table as the agent names it.  The catalog server's options travel as
 * request headers: they are what the agent needs to reach the catalog, and
 * they belong to that catalog rather than to the agent.  Credentials travel
 * apart, in the request's StorageConfig.credentials, which the contract marks
 * sensitive; each is registered as a secret first so that no error can quote
 * it.
 */
static void
agent_table_ref(const MetaCtx *ctx, AgentTableRef *ref)
{
	int			i;

	for (i = 0; i < ctx->n_credential_props; i++)
		dl_error_add_secret(ctx->credential_props[i].value);

	ref->catalog = ctx->catalog_name;
	ref->namespace_name = ctx->namespace_name;
	ref->table = ctx->table_name;
	ref->headers = ctx->catalog_props;
	ref->n_headers = Max(ctx->n_catalog_props, 0);
	ref->credentials = ctx->credential_props;
	ref->n_credentials = Max(ctx->n_credential_props, 0);
}

/*
 * Around every trip into the gRPC client: the wait event says what the
 * backend is doing while it is gone, and the clock and the count feed the
 * usage an EXPLAIN reports.
 */
static void
agent_call_enter(instr_time *start)
{
	INSTR_TIME_SET_CURRENT(*start);
	pgstat_report_wait_start(PG_WAIT_EXTENSION);
}

static void
agent_call_leave(const AgentCall *call, const instr_time *start)
{
	instr_time	elapsed;

	pgstat_report_wait_end();
	INSTR_TIME_SET_CURRENT(elapsed);
	INSTR_TIME_SUBTRACT(elapsed, *start);
	usage.calls += call->rpcs;
	usage.elapsed_us += INSTR_TIME_GET_MICROSEC(elapsed);
}

/*
 * The last step of every engine method.  A call that stopped for a cancel
 * reports as the cancel: the C++ half could only notice it, and with its
 * frames gone, this is where PostgreSQL can act on it.  Everything the call
 * produced has been released or handed over by now, so the longjmp strands
 * nothing.
 */
static DlErrCode
agent_call_return(const AgentCall *call, DlErrCode rc)
{
	if (call->cancelled)
		CHECK_FOR_INTERRUPTS();
	return rc;
}

static MetaTable *
agent_meta_table(const AgentTable *table)
{
	MetaTable  *out = palloc0(sizeof(MetaTable));

	if (table->metadata_location != NULL && table->metadata_location[0] != '\0')
		out->metadata_location = pstrdup(table->metadata_location);
	if (table->table_uuid != NULL && table->table_uuid[0] != '\0')
		out->table_uuid = pstrdup(table->table_uuid);
	out->snapshot_id = table->snapshot_id;
	return out;
}

static DlErrCode
agent_load_table(const MetaCtx *ctx, MetaTable **out)
{
	AgentCall	call;
	AgentTableRef ref;
	AgentTable	table = {0};
	instr_time	start;
	DlErrCode	rc;

	*out = NULL;
	if ((rc = agent_call_init(&call, "load_table")) != DL_OK)
		return rc;
	agent_table_ref(ctx, &ref);

	agent_call_enter(&start);
	rc = AgentRpcLoadTable(&call, &ref, &table);
	agent_call_leave(&call, &start);

	if (rc == DL_OK)
		*out = agent_meta_table(&table);
	AgentRpcFreeTable(&table);
	return agent_call_return(&call, rc);
}

static DlErrCode
agent_create_table(const MetaCtx *ctx, const MetaTableDef *def, MetaTable **out)
{
	AgentCall	call;
	AgentTableRef ref;
	AgentTable	table = {0};
	instr_time	start;
	DlErrCode	rc;

	*out = NULL;
	if ((rc = agent_call_init(&call, "create_table")) != DL_OK)
		return rc;
	agent_table_ref(ctx, &ref);

	agent_call_enter(&start);
	rc = AgentRpcCreateTable(&call, &ref, def != NULL ? def->schema_json : NULL,
							 def != NULL ? def->partition_spec_json : NULL,
							 &table);
	agent_call_leave(&call, &start);

	if (rc == DL_OK)
		*out = agent_meta_table(&table);
	AgentRpcFreeTable(&table);
	return agent_call_return(&call, rc);
}

/*
 * The agent drops a table only when told which one by its UUID, so that a
 * table dropped and recreated under the same name is never the one removed.
 * The vtable names a table via MetaCtx alone, so the UUID is loaded first
 * before issuing DropTable.
 */
static DlErrCode
agent_drop_table(const MetaCtx *ctx, bool purge)
{
	AgentCall	call;
	AgentTableRef ref;
	AgentTable	table = {0};
	instr_time	start;
	DlErrCode	rc;

	if ((rc = agent_call_init(&call, "drop_table")) != DL_OK)
		return rc;
	agent_table_ref(ctx, &ref);

	agent_call_enter(&start);
	rc = AgentRpcLoadTable(&call, &ref, &table);
	if (rc == DL_OK && !call.cancelled)
		rc = AgentRpcDropTable(&call, &ref, purge, table.table_uuid);
	agent_call_leave(&call, &start);

	AgentRpcFreeTable(&table);
	return agent_call_return(&call, rc);
}

static DlErrCode
agent_table_exists(const MetaCtx *ctx, bool *exists)
{
	AgentCall	call;
	AgentTableRef ref;
	instr_time	start;
	DlErrCode	rc;

	*exists = false;
	if ((rc = agent_call_init(&call, "table_exists")) != DL_OK)
		return rc;
	agent_table_ref(ctx, &ref);

	agent_call_enter(&start);
	rc = AgentRpcTableExists(&call, &ref, exists);
	agent_call_leave(&call, &start);

	return agent_call_return(&call, rc);
}

/* The engine's view of written files as the client's; the strings are shared. */
static AgentDataFile *
agent_data_files(const MetaDataFile *files, int nfiles)
{
	AgentDataFile *out = palloc(Max(nfiles, 1) * sizeof(AgentDataFile));
	int			i;

	for (i = 0; i < nfiles; i++)
	{
		out[i].path = files[i].path;
		out[i].file_size = files[i].file_size;
		out[i].record_count = files[i].record_count;
		out[i].content = files[i].content;
		out[i].partition_json = files[i].partition_json;
	}
	return out;
}

/*
 * Staging a write (append or update) is the agent's half of a write; making
 * the staged version current is the catalog's, and with the Builtin catalog
 * that is a row on the coordinator, not a call.
 */
static DlErrCode
agent_stage_write(const MetaCtx *ctx, const char *operation,
				  const MetaDataFile *req_files, int nfiles,
				  const char *operation_id, const char *expected_table_uuid,
				  bool is_update, int64_t starting_snapshot_id,
				  MetaStageResult *out)
{
	AgentCall	call;
	AgentTableRef ref;
	AgentDataFile *files;
	char	   *staging_id = NULL;
	instr_time	start;
	DlErrCode	rc;

	out->staging_id = NULL;
	if ((rc = agent_call_init(&call, operation)) != DL_OK)
		return rc;
	agent_table_ref(ctx, &ref);
	files = agent_data_files(req_files, nfiles);

	agent_call_enter(&start);
	if (is_update)
		rc = AgentRpcUpdate(&call, &ref, files, nfiles, operation_id,
							expected_table_uuid, starting_snapshot_id,
							&staging_id);
	else
		rc = AgentRpcAppend(&call, &ref, files, nfiles, operation_id,
							expected_table_uuid, &staging_id);
	agent_call_leave(&call, &start);

	PG_TRY();
	{
		if (rc == DL_OK)
			out->staging_id = pstrdup(staging_id);
	}
	PG_FINALLY();
	{
		free(staging_id);
	}
	PG_END_TRY();
	pfree(files);
	return agent_call_return(&call, rc);
}

static DlErrCode
agent_append(const MetaCtx *ctx, const MetaAppendRequest *request,
			 MetaStageResult *out)
{
	return agent_stage_write(ctx, "append", request->files, request->nfiles,
							 request->operation_id, request->expected_table_uuid,
							 false, META_NO_SNAPSHOT, out);
}

static DlErrCode
agent_update(const MetaCtx *ctx, const MetaUpdateRequest *request,
			 MetaStageResult *out)
{
	return agent_stage_write(ctx, "update", request->files, request->nfiles,
							 request->operation_id, request->expected_table_uuid,
							 true, request->starting_snapshot_id, out);
}

/* Only a catalog commits; a table reached by location is committed by its owner. */
static DlErrCode
agent_commit_append(const MetaCtx *ctx, const MetaCommitAppendRequest *request,
					MetaCommitResult *out)
{
	dl_error_set(DL_ERR_NOT_SUPPORTED, "commit_append", NULL,
				 "committing through a catalog is not supported yet");
	return DL_ERR_NOT_SUPPORTED;
}

static DlErrCode
agent_commit_update(const MetaCtx *ctx, const MetaCommitUpdateRequest *request,
					MetaCommitResult *out)
{
	dl_error_set(DL_ERR_NOT_SUPPORTED, "commit_update", NULL,
				 "committing through a catalog is not supported yet");
	return DL_ERR_NOT_SUPPORTED;
}

/*
 * The whole plan is read before the first batch is handed out, so the
 * iterator holds one batch.  A scan wants every file before it starts anyway:
 * the list goes to the segments in the plan.
 */
struct MetaFragmentIter
{
	MetaFragmentBatch batch;
	bool		returned;
};

/*
 * Whole files only: the reader works in row groups and cannot start at the
 * byte offset a split names, so the split size is as large as it goes.
 */
#define AGENT_WHOLE_FILE_SPLIT	PG_INT64_MAX

static DlErrCode
agent_get_fragment(const MetaCtx *ctx, const char *metadata_location,
				   const MetaFilterExpr *filter, uint32_t batch_hint,
				   MetaFragmentIter **out)
{
	AgentCall	call;
	AgentTableRef ref;
	AgentPlan	plan = {0};
	MetaFragmentIter *iter;
	instr_time	start;
	DlErrCode	rc;
	int			i;

	*out = NULL;
	if ((rc = agent_call_init(&call, "get_fragment")) != DL_OK)
		return rc;
	agent_table_ref(ctx, &ref);

	agent_call_enter(&start);
	rc = AgentRpcGetFragment(&call, &ref, metadata_location,
							 AGENT_WHOLE_FILE_SPLIT, &plan);
	agent_call_leave(&call, &start);

	if (rc == DL_OK)
	{
		/*
		 * Copy into the caller's memory context under PG_TRY/PG_FINALLY so
		 * AgentRpcFreePlan() releases the malloc()ed plan even if palloc()
		 * raises ERROR.
		 */
		PG_TRY();
		{
			MetaFragmentBatch *batch;

			iter = palloc0(sizeof(MetaFragmentIter));
			batch = &iter->batch;
			batch->nfragments = plan.nfragments;
			batch->fragments = palloc0(Max(plan.nfragments, 1) * sizeof(MetaFragment));
			for (i = 0; i < plan.nfragments; i++)
			{
				const AgentFragment *from = &plan.fragments[i];
				MetaFragment *to = &batch->fragments[i];

				to->path = pstrdup(from->path);
				to->file_size = from->file_size;
				to->record_count = from->record_count;
				if (from->partition_json != NULL)
					to->partition_json = pstrdup(from->partition_json);
				to->ndeletes = from->ndeletes;
				if (from->ndeletes > 0)
				{
					to->deletes = palloc(from->ndeletes * sizeof(int));
					memcpy(to->deletes, from->deletes, from->ndeletes * sizeof(int));
				}
			}
			batch->ndelete_paths = plan.ndelete_paths;
			batch->delete_paths = palloc0(Max(plan.ndelete_paths, 1) * sizeof(char *));
			for (i = 0; i < plan.ndelete_paths; i++)
				batch->delete_paths[i] = pstrdup(plan.delete_paths[i]);
			*out = iter;
		}
		PG_FINALLY();
		{
			AgentRpcFreePlan(&plan);
		}
		PG_END_TRY();
	}
	else
		AgentRpcFreePlan(&plan);
	return agent_call_return(&call, rc);
}

static DlErrCode
agent_fragment_iter_next_batch(MetaFragmentIter *iter, MetaFragmentBatch **out)
{
	if (iter->returned || iter->batch.nfragments == 0)
	{
		*out = NULL;
		return DL_OK;
	}
	iter->returned = true;
	*out = &iter->batch;
	return DL_OK;
}

static void
agent_fragment_iter_close(MetaFragmentIter *iter)
{
	/* Everything is in the caller's memory context; nothing else to release. */
}

int
agent_channel_count(void)
{
	return AgentRpcChannelCount();
}

#else							/* !DL_HAVE_GRPC */

/*
 * Built without gRPC, the engine is still the one registered -- a build does
 * not get to pick a different engine by what it found on the machine -- but
 * every call refuses, saying why, the way an s3:// location does in a build
 * without the AWS SDK.
 */
static DlErrCode
agent_not_built(const char *operation)
{
	dl_error_set(DL_ERR_NOT_SUPPORTED, operation, NULL,
				 "datalake_fdw was built without gRPC, so it cannot reach the "
				 "datalake agent; rebuild it where pkg-config finds grpc++ and "
				 "protobuf");
	return DL_ERR_NOT_SUPPORTED;
}

static DlErrCode
agent_load_table(const MetaCtx *ctx, MetaTable **out)
{
	*out = NULL;
	return agent_not_built("load_table");
}

static DlErrCode
agent_create_table(const MetaCtx *ctx, const MetaTableDef *def, MetaTable **out)
{
	*out = NULL;
	return agent_not_built("create_table");
}

static DlErrCode
agent_drop_table(const MetaCtx *ctx, bool purge)
{
	return agent_not_built("drop_table");
}

static DlErrCode
agent_table_exists(const MetaCtx *ctx, bool *exists)
{
	*exists = false;
	return agent_not_built("table_exists");
}

static DlErrCode
agent_append(const MetaCtx *ctx, const MetaAppendRequest *request,
			 MetaStageResult *out)
{
	out->staging_id = NULL;
	return agent_not_built("append");
}

static DlErrCode
agent_commit_append(const MetaCtx *ctx, const MetaCommitAppendRequest *request,
					MetaCommitResult *out)
{
	return agent_not_built("commit_append");
}

static DlErrCode
agent_update(const MetaCtx *ctx, const MetaUpdateRequest *request,
			 MetaStageResult *out)
{
	out->staging_id = NULL;
	return agent_not_built("update");
}

static DlErrCode
agent_commit_update(const MetaCtx *ctx, const MetaCommitUpdateRequest *request,
					MetaCommitResult *out)
{
	return agent_not_built("commit_update");
}

static DlErrCode
agent_get_fragment(const MetaCtx *ctx, const char *metadata_location,
				   const MetaFilterExpr *filter, uint32_t batch_hint,
				   MetaFragmentIter **out)
{
	*out = NULL;
	return agent_not_built("get_fragment");
}

static DlErrCode
agent_fragment_iter_next_batch(MetaFragmentIter *iter, MetaFragmentBatch **out)
{
	*out = NULL;
	return agent_not_built("get_fragment");
}

static void
agent_fragment_iter_close(MetaFragmentIter *iter)
{
}

int
agent_channel_count(void)
{
	return 0;
}

#endif							/* DL_HAVE_GRPC */

static const IcebergMetaEngine agent_engine =
{
	.abi_version = DL_META_ENGINE_ABI_VERSION,
	.struct_size = sizeof(IcebergMetaEngine),
	.capabilities = DL_CAP_TABLE_LIFECYCLE | DL_CAP_APPEND | DL_CAP_UPDATE |
	DL_CAP_GET_FRAGMENT,
	.name = "agent",
	.load_table = agent_load_table,
	.create_table = agent_create_table,
	.drop_table = agent_drop_table,
	.table_exists = agent_table_exists,
	.append = agent_append,
	.commit_append = agent_commit_append,
	.update = agent_update,
	.commit_update = agent_commit_update,
	.get_fragment = agent_get_fragment,
	.fragment_iter_next_batch = agent_fragment_iter_next_batch,
	.fragment_iter_close = agent_fragment_iter_close
};

const IcebergMetaEngine *
AgentMetaEngine(void)
{
	return &agent_engine;
}

DlErrCode
RegisterAgentMetaEngine(void)
{
	return RegisterMetaEngine(&agent_engine);
}
