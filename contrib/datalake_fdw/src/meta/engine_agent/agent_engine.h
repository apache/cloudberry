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
 * agent_engine.h
 *	  The metadata engine that reaches the datalake agent over gRPC.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/meta/engine_agent/agent_engine.h
 *
 *-------------------------------------------------------------------------
 */

#ifndef AGENT_ENGINE_H
#define AGENT_ENGINE_H

#include "meta/iceberg_meta_engine.h"

struct ExplainState;

/* Define the settings, whichever engine ends up registered. */
extern void agent_engine_define_gucs(void);

extern const IcebergMetaEngine *AgentMetaEngine(void);
extern DlErrCode RegisterAgentMetaEngine(void);

/*
 * What this backend has spent talking to the agent: how many RPCs it started
 * and how long the engine calls that carried them took.  Both only grow; a
 * caller that wants the cost of one piece of work takes a reading before and
 * subtracts it from one after.
 */
typedef struct AgentRpcUsage
{
	uint64		calls;
	uint64		elapsed_us;
} AgentRpcUsage;

extern void agent_rpc_usage(AgentRpcUsage *usage);

/*
 * Add the RPCs made since `since` to an EXPLAIN ANALYZE, as a scan node's
 * explain callback would.  Nothing is added without ANALYZE.
 */
extern void agent_rpc_explain(struct ExplainState *es, const AgentRpcUsage *since);

/* How many channels this backend holds open; 0 when built without gRPC. */
extern int	agent_channel_count(void);

#endif							/* AGENT_ENGINE_H */
