-- The metadata engine contract against the agent engine, over gRPC.
--
-- It runs against whatever DATALAKE_TEST_AGENT_ENDPOINT names -- the real
-- datalake agent in CI -- and otherwise against the test agent under
-- test/fake_agent, which keeps tables in memory.  Two outcomes are expected:
-- this file's, where the agent carries the lifecycle, and the _1 alternative,
-- where every operation is refused as not implemented yet, which is what the
-- agent answers until its Iceberg operations land.  Either way the handshake,
-- the version check and the error detail have been through the real wire.
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS datalake_fdw;
CREATE EXTENSION IF NOT EXISTS datalake_fdw_test;
RESET client_min_messages;

\set ECHO none
\set endpoint ''
\getenv endpoint DATALAKE_TEST_AGENT_ENDPOINT
SELECT coalesce(nullif(:'endpoint', ''), 'unix:///tmp/dl_fake_agent/main.sock')
	AS endpoint \gset
SET datalake_fdw.agent_address = :'endpoint';
-- A real agent keeps what it is given, so each run names its own tables.
SELECT 'conformance_t_' || to_char(clock_timestamp(), 'YYYYMMDDHH24MISSUS') AS tbl,
	   'conformance_t2_' || to_char(clock_timestamp(), 'YYYYMMDDHH24MISSUS') AS tbl2 \gset
\set ECHO all

\set engine agent
\set catalog conformance_cat
\set ns conformance_ns

\i test/automation/sqlrepo/smoke/meta_conformance/sql/meta_conformance_body.sql

-- One channel, however many calls.
SELECT datalake_agent_channels() AS channels;
