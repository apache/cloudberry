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
 * meta_engine_init.c
 *	  Registration of the metadata engine this build provides.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/meta/meta_engine_init.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "common/dl_err.h"
#include "meta/engine_agent/agent_engine.h"
#include "meta/engine_stub/stub_engine.h"
#include "meta/meta_engine_init.h"
#include "utils/guc.h"

/*
 * Which engine a regression cluster registers in place of the agent.
 *
 * This is not a way to choose an engine.  A production build has exactly one,
 * the agent, and nothing in a table or in the configuration picks another;
 * that is what keeps a table from being reinterpreted by a later change.  The
 * one exception is the regression suite: the DDL tests describe what the
 * access method does around a metadata engine, not what a particular catalog
 * answers, and they have to run on a machine with no agent at all.  So a
 * cluster built for them is started with this set to "stub", and the stub --
 * which only reports what it would have done -- is registered instead.
 *
 * It can only be set at server start, it is left out of SHOW ALL and the
 * sample file, and only the empty string or "stub" is accepted by its check
 * hook (invalid postgresql.conf values warn and fall back to the default).
 * The engine conformance suite does not depend on it: it calls both vtables
 * directly.
 */
static char *meta_engine_for_testing;

static bool
check_meta_engine_for_testing(char **newval, void **extra, GucSource source)
{
	if (strcmp(*newval, "") == 0 || strcmp(*newval, "stub") == 0)
		return true;
	GUC_check_errdetail("The only engine that can stand in for the agent is \"stub\".");
	return false;
}

/* Called from _PG_init. */
void
DatalakeRegisterMetaEngines(void)
{
	DlErrCode	rc;

	agent_engine_define_gucs();

	DefineCustomStringVariable("datalake_fdw.meta_engine_for_testing",
							   "Registers a test engine in place of the datalake agent.",
							   "For the regression suite only.",
							   &meta_engine_for_testing,
							   "",
							   PGC_POSTMASTER,
							   GUC_NOT_IN_SAMPLE | GUC_NO_SHOW_ALL,
							   check_meta_engine_for_testing,
							   NULL,
							   NULL);

	if (strcmp(meta_engine_for_testing, "stub") == 0)
		rc = RegisterStubMetaEngine();
	else
		rc = RegisterAgentMetaEngine();

	if (rc != DL_OK)
		elog(ERROR, "datalake_fdw: failed to register the metadata engine: %s",
			 dl_err_message(rc));
}
