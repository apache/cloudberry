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
 * stub_location.h
 *	  The mark on every location the stub engine invents.
 *
 * Plain C with no server header, so that the C++ half of the agent client
 * can include it too.
 *
 * IDENTIFICATION
 *	  contrib/datalake_fdw/src/meta/engine_stub/stub_location.h
 *
 *-------------------------------------------------------------------------
 */

#ifndef STUB_LOCATION_H
#define STUB_LOCATION_H

#include <stdbool.h>
#include <string.h>

/*
 * The stub engine writes no file, so a table it created points at a version
 * nobody wrote.  This mark, at the start of every location the stub invents,
 * is what tells such a table from a real one: the stub answers only for a
 * location that carries it, and the agent client refuses a request that
 * names one.  No storage scheme looks like it.
 */
#define STUB_ENGINE_LOCATION_MARK	"test-stub-engine:"

/* Whether `location` is one the stub engine invented. */
static inline bool
stub_engine_location(const char *location)
{
	return location != NULL &&
		strncmp(location, STUB_ENGINE_LOCATION_MARK,
				sizeof(STUB_ENGINE_LOCATION_MARK) - 1) == 0;
}

#endif							/* STUB_LOCATION_H */
