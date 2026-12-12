/*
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
 * contrib/datalake_fdw/datalake_fdw_test--1.0.sql
 */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION datalake_fdw_test" to load this file. \quit

/*
 * Both functions name a path on the server's file system and run as the
 * operating system user the server does, so they are as privileged as
 * pg_read_server_files and are granted the same way: to nobody, until someone
 * decides otherwise.
 *
 * The reader is pinned to the coordinator.  Without that the planner may put a
 * function scan on the segments, where each of them would read the whole file
 * and the rows would come back as many times as there are segments.  The writer
 * cannot say the same -- EXECUTE ON is only accepted for a set-returning
 * function -- but it does not need to: it is called in a target list with no
 * FROM clause, which is evaluated on the coordinator, and the query it runs is
 * dispatched from there like any other.
 */
CREATE FUNCTION datalake_parquet_write(path text,
									   query text,
									   row_group_size int DEFAULT 0,
									   compression text DEFAULT '',
									   volume text DEFAULT NULL)
-- Not STRICT: volume defaults to NULL, and a strict function would answer NULL
-- rather than run.  The required arguments are checked in C instead.
RETURNS bigint AS 'MODULE_PATHNAME' LANGUAGE C VOLATILE;

REVOKE EXECUTE ON FUNCTION datalake_parquet_write(text, text, int, text, text)
	FROM PUBLIC;

-- field_ids names, for each column of the definition list, the Iceberg field
-- id it is read from; empty reads the file as it is, column for column.
CREATE FUNCTION datalake_parquet_read(path text,
									  first_row_group int DEFAULT 0,
									  n_row_groups int DEFAULT 0,
									  field_ids int[] DEFAULT '{}',
									  volume text DEFAULT NULL)
RETURNS SETOF record AS 'MODULE_PATHNAME' LANGUAGE C EXECUTE ON COORDINATOR;

REVOKE EXECUTE ON FUNCTION datalake_parquet_read(text, int, int, int[], text)
	FROM PUBLIC;

-- Test-only storage contract functions.
CREATE FUNCTION datalake_storage_write_text(uri text, content text,
											 kv text[] DEFAULT NULL)
RETURNS bigint AS 'MODULE_PATHNAME' LANGUAGE C VOLATILE;
CREATE FUNCTION datalake_storage_read_text(uri text, kv text[] DEFAULT NULL)
RETURNS text AS 'MODULE_PATHNAME' LANGUAGE C VOLATILE;
CREATE FUNCTION datalake_storage_list(uri text, kv text[] DEFAULT NULL)
RETURNS SETOF text AS 'MODULE_PATHNAME'
LANGUAGE C VOLATILE EXECUTE ON COORDINATOR;
CREATE FUNCTION datalake_storage_delete(uri text, kv text[] DEFAULT NULL)
RETURNS boolean AS 'MODULE_PATHNAME' LANGUAGE C VOLATILE;
CREATE FUNCTION datalake_storage_probe(scheme text)
RETURNS text AS 'MODULE_PATHNAME' LANGUAGE C VOLATILE;
CREATE FUNCTION datalake_storage_register_bad(kind text)
RETURNS text AS 'MODULE_PATHNAME' LANGUAGE C VOLATILE;

REVOKE EXECUTE ON FUNCTION datalake_storage_write_text(text, text, text[]) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION datalake_storage_read_text(text, text[]) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION datalake_storage_list(text, text[]) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION datalake_storage_delete(text, text[]) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION datalake_storage_probe(text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION datalake_storage_register_bad(text) FROM PUBLIC;

/*
 * The metadata engines.  One cluster registers one engine, and the
 * conformance suite runs the same scenarios against each, so these call an
 * engine's vtable directly: "stub", "agent", or "registered" for whichever the
 * cluster has.  The agent ones reach whatever datalake_fdw.agent_address
 * names, as the server's operating system user, so they are granted to nobody.
 */
CREATE FUNCTION datalake_meta_call(engine text, op text, catalog text,
								   namespace text, tbl text,
								   purge boolean DEFAULT false,
								   options text[] DEFAULT NULL,
								   report boolean DEFAULT false)
RETURNS text AS 'MODULE_PATHNAME' LANGUAGE C VOLATILE;
CREATE FUNCTION datalake_agent_rpc_calls()
RETURNS bigint AS 'MODULE_PATHNAME' LANGUAGE C VOLATILE;
CREATE FUNCTION datalake_agent_rpc_explain(calls_before bigint)
RETURNS text AS 'MODULE_PATHNAME' LANGUAGE C VOLATILE STRICT;
CREATE FUNCTION datalake_agent_channels()
RETURNS integer AS 'MODULE_PATHNAME' LANGUAGE C VOLATILE;

REVOKE EXECUTE ON FUNCTION datalake_meta_call(text, text, text, text, text,
											  boolean, text[], boolean) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION datalake_agent_rpc_calls() FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION datalake_agent_rpc_explain(bigint) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION datalake_agent_channels() FROM PUBLIC;

-- The Builtin catalog's pointer swap, which a write commits with.  Its rows
-- are on the coordinator, and it refuses to run anywhere else.
CREATE FUNCTION datalake_builtin_swap(tbl regclass, base text, next text)
RETURNS void AS 'MODULE_PATHNAME' LANGUAGE C VOLATILE STRICT;

REVOKE EXECUTE ON FUNCTION datalake_builtin_swap(regclass, text, text) FROM PUBLIC;

-- One value through one of Iceberg's partition transforms -- "identity",
-- "day", "bucket[16]", "truncate[4]", ... -- as the single-value JSON a
-- partition field holds for it.  The value is given as text and read as the
-- type named, modifier included, so a numeric's scale is the one declared.
CREATE FUNCTION datalake_iceberg_transform(transform text, value text, type text)
RETURNS text AS 'MODULE_PATHNAME' LANGUAGE C IMMUTABLE STRICT;
