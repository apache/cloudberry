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
 * agent_rpc.h
 *	  The boundary between the agent engine and its gRPC client.
 *
 * Everything on the far side of this header is C++ built on gRPC; everything
 * on the near side is C that runs inside PostgreSQL.  The two never share a
 * failure mechanism: a function here returns a DlErrCode and records what went
 * wrong with dl_error_set(), and no C++ exception and no PostgreSQL longjmp
 * crosses it in either direction.  That is also why nothing below names a
 * server type: the C++ side does not include postgres.h, whose macros do not
 * survive contact with the standard C++ headers, and so it cannot raise or
 * allocate the PostgreSQL way even by mistake.  Objects it hands back are
 * malloc()ed and released with AgentRpcFreeTable(), AgentRpcFreePlan(), or
 * free() (for staging_id) when the caller is done.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/meta/engine_agent/agent_rpc.h
 *
 *-------------------------------------------------------------------------
 */

#ifndef AGENT_RPC_H
#define AGENT_RPC_H

#include <stdbool.h>
#include <stdint.h>

#include "common/dl_err.h"
#include "common/dl_kv.h"

#ifdef __cplusplus
extern "C" {
#endif

/*
 * One engine call, which may span several RPCs (a handshake on first use of a
 * channel, or a load followed by a drop).  The caller zeroes `rpcs` and
 * `cancelled` once at call start; each AgentRpc* call accumulates into them.
 */
typedef struct AgentCall
{
	/* What the call goes to, and how long each RPC may take. */
	const char *endpoint;		/* "unix:///path", or "host:port" over TLS */
	const char *token;			/* bearer token, required over TCP */
	const char *tls_ca_file;	/* PEM roots for TCP; NULL or "" for the
								 * system's */
	int			timeout_ms;

	/*
	 * Polled while an RPC is in flight.  It may only read state -- it is called
	 * from C++ -- and answering true abandons the call.
	 */
	bool		(*cancel_requested) (void);

	/* What happened, for the caller's accounting. */
	int			rpcs;			/* RPCs that were started */
	bool		cancelled;		/* stopped because cancel_requested said so */
} AgentCall;

/* Which table, as the agent names it. */
typedef struct AgentTableRef
{
	const char *catalog;
	const char *namespace_name;
	const char *table;
	/* Sent as request headers: what the agent needs to reach the catalog. */
	const DlKeyValue *headers;
	int			n_headers;
	/* Sent as StorageConfig.credentials, which the contract marks sensitive. */
	const DlKeyValue *credentials;
	int			n_credentials;
} AgentTableRef;

/*
 * A loaded or created table.  Both strings are malloc()ed, either may be NULL.
 * snapshot_id is the version's current snapshot, -1 when it has none (0 is a
 * snapshot id like any other).
 */
typedef struct AgentTable
{
	char	   *metadata_location;
	char	   *table_uuid;
	int64_t		snapshot_id;
} AgentTable;

extern DlErrCode AgentRpcLoadTable(AgentCall *call, const AgentTableRef *ref,
								   AgentTable *out);
extern DlErrCode AgentRpcCreateTable(AgentCall *call, const AgentTableRef *ref,
									 const char *schema_json,
									 const char *partition_spec_json,
									 AgentTable *out);
extern DlErrCode AgentRpcDropTable(AgentCall *call, const AgentTableRef *ref,
								   bool purge, const char *expected_table_uuid);
extern DlErrCode AgentRpcTableExists(AgentCall *call, const AgentTableRef *ref,
									 bool *exists);

/*
 * A file a write produced, for AgentRpcAppend and AgentRpcUpdate: the
 * caller's strings, only read.  content is Iceberg's: 0 for a data file, 1
 * for a position delete file.  partition_json is the file's partition, NULL
 * or empty for an unpartitioned table.
 */
typedef struct AgentDataFile
{
	const char *path;
	int64_t		file_size;
	int64_t		record_count;
	int			content;
	const char *partition_json;
} AgentDataFile;

/*
 * Stage an append on the version `ref` names by its metadata location.
 * *staging_id is the new metadata file, malloc()ed; nothing points at it yet.
 */
extern DlErrCode AgentRpcAppend(AgentCall *call, const AgentTableRef *ref,
								const AgentDataFile *files, int nfiles,
								const char *operation_id,
								const char *expected_table_uuid,
								char **staging_id);

/*
 * Stage an UPDATE or DELETE the same way: data files and position delete
 * files in one snapshot, checked by the agent against whatever was committed
 * since `starting_snapshot_id`, the snapshot the statement read, or -1 for a
 * version with none.
 */
extern DlErrCode AgentRpcUpdate(AgentCall *call, const AgentTableRef *ref,
								const AgentDataFile *files, int nfiles,
								const char *operation_id,
								const char *expected_table_uuid,
								int64_t starting_snapshot_id,
								char **staging_id);

/*
 * A planned file: path malloc()ed.  deletes are the position delete files
 * that apply to it, as indexes into the plan's pool; malloc()ed, NULL when
 * there are none.
 */
typedef struct AgentFragment
{
	char	   *path;
	int64_t		file_size;
	int64_t		record_count;
	char	   *partition_json;
	int			ndeletes;
	int		   *deletes;
} AgentFragment;

/* A scan's plan: its files, and each delete file once. */
typedef struct AgentPlan
{
	AgentFragment *fragments;
	int			nfragments;
	char	  **delete_paths;
	int			ndelete_paths;
} AgentPlan;

/*
 * Every file of the version at `metadata_location`, read to the end of the
 * stream.  Each is a whole file: `split_size` is passed as the agent's split
 * size, and a file the agent still splits is refused, because the reader
 * works in row groups and cannot start at a byte offset.  So is an equality
 * delete file, which the reader cannot apply.  Everything in the plan is
 * malloc()ed; AgentRpcFreePlan() releases it.
 */
extern DlErrCode AgentRpcGetFragment(AgentCall *call, const AgentTableRef *ref,
									 const char *metadata_location,
									 int64_t split_size, AgentPlan *plan);
extern void AgentRpcFreePlan(AgentPlan *plan);

/* Release what a load or create handed back; safe on an empty one. */
extern void AgentRpcFreeTable(AgentTable *table);

/* How many channels this backend holds open, for the tests. */
extern int	AgentRpcChannelCount(void);

#ifdef __cplusplus
}
#endif

#endif							/* AGENT_RPC_H */
