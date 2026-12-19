-- The metadata engine contract against the agent engine, over gRPC, with the
-- test agent under test/fake_agent, which keeps tables in memory and carries
-- the whole lifecycle.  fake_agents.sh starts it for the run and says where in
-- FAKE_AGENT_RUN_DIR.  The handshake, the version check and the error detail
-- go through the real wire; meta_conformance_agent_unimplemented makes the
-- same calls to a real agent.
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS datalake_fdw;
CREATE EXTENSION IF NOT EXISTS datalake_fdw_test;
RESET client_min_messages;

\set ECHO none
\getenv run_dir FAKE_AGENT_RUN_DIR
SELECT 'unix://' || :'run_dir' || '/main.sock' AS endpoint \gset
SET datalake_fdw.agent_address = :'endpoint';
SELECT 'conformance_t_' || to_char(clock_timestamp(), 'YYYYMMDDHH24MISSUS') AS tbl,
	   'conformance_t2_' || to_char(clock_timestamp(), 'YYYYMMDDHH24MISSUS') AS tbl2 \gset
\set ECHO all

\set engine agent
\set catalog conformance_cat
\set ns conformance_ns

\i test/automation/sqlrepo/smoke/meta_conformance/sql/meta_conformance_body.sql

-- One channel, however many calls.
SELECT datalake_agent_channels() AS channels;
