-- The metadata engine contract against the stub engine, which holds nothing
-- and reports what it would have done.
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS datalake_fdw;
CREATE EXTENSION IF NOT EXISTS datalake_fdw_test;
RESET client_min_messages;

\set engine stub
\set catalog conformance_cat
\set ns conformance_ns
\set tbl conformance_t
\set tbl2 conformance_t2

-- pg_regress feeds the script to psql on standard input, so there is no
-- script directory for \ir to resolve against; the path is relative to where
-- make runs, which is the module's own directory.
\i test/automation/sqlrepo/smoke/meta_conformance/sql/meta_conformance_body.sql

-- The stub has nothing to reach, so it never starts an RPC.
SELECT datalake_agent_rpc_calls() AS rpcs;
