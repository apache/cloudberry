-- The agent engine's plumbing against a real datalake agent: the handshake,
-- the agent's error detail, a deadline, a cancel and an agent that is down.
-- It runs where DATALAKE_TEST_AGENT_ENDPOINT names the agent and
-- DATALAKE_TEST_AGENT_PID its process, which is stopped and resumed with
-- signals to make it slow on demand.
--
-- What the agent answers changes as its operations land, so an answer is
-- reduced to whether it came from the agent: success, or a failure the agent
-- described.  A transport failure is neither.
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS datalake_fdw;
CREATE EXTENSION IF NOT EXISTS datalake_fdw_test;
RESET client_min_messages;

\set ECHO none
\getenv endpoint DATALAKE_TEST_AGENT_ENDPOINT
\getenv agent_pid DATALAKE_TEST_AGENT_PID
SET datalake_fdw.agent_address = :'endpoint';
CREATE FUNCTION pg_temp.answered(answer text) RETURNS boolean
	LANGUAGE sql AS $$
	SELECT answer LIKE 'OK%' OR (answer LIKE '% with detail' AND answer NOT LIKE 'IO %')
$$;
\set ECHO all

-- The handshake: a health check, then the call; then only the call.
SELECT datalake_agent_rpc_calls() AS calls_before \gset
SELECT pg_temp.answered(datalake_meta_call('agent', 'exists', 'c', 'ns', 'real_t'))
	AS first_call_answered;
SELECT datalake_agent_rpc_calls() - :calls_before AS rpcs_first_call;
SELECT pg_temp.answered(datalake_meta_call('agent', 'exists', 'c', 'ns', 'real_t'))
	AS second_call_answered;
SELECT datalake_agent_rpc_calls() - :calls_before AS rpcs_after_second;

-- A failure the agent describes arrives with its detail.
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 'real_missing') LIKE '% with detail'
	AS failure_has_detail;

-- Deadline: an agent that has stopped answering is reported once the deadline
-- passes.
\set ECHO none
SELECT format('COPY (SELECT 1) TO PROGRAM %L', 'kill -STOP ' || :'agent_pid') \gexec
\set ECHO all
SET datalake_fdw.agent_timeout = '500ms';
SELECT clock_timestamp() AS t0 \gset
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'real_t') AS while_stopped;
SELECT clock_timestamp() - :'t0'::timestamptz BETWEEN interval '450 ms' AND interval '3 s'
	AS failed_at_deadline;
RESET datalake_fdw.agent_timeout;

-- Cancel: the same call gives way to a cancel at once.
SET statement_timeout = '300ms';
SELECT clock_timestamp() AS t0 \gset
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'real_t');
RESET statement_timeout;
SELECT clock_timestamp() - :'t0'::timestamptz < interval '3 s' AS cancelled_promptly;

-- Resumed, the agent answers on the same channel.
\set ECHO none
SELECT format('COPY (SELECT 1) TO PROGRAM %L', 'kill -CONT ' || :'agent_pid') \gexec
\set ECHO all
SELECT pg_temp.answered(datalake_meta_call('agent', 'exists', 'c', 'ns', 'real_t'))
	AS answered_after_resume;
SELECT datalake_agent_channels() AS channels;

-- An agent that is not there: a clear error at once.
SET datalake_fdw.agent_address = 'unix:///tmp/dl_no_agent_here.sock';
SELECT clock_timestamp() AS t0 \gset
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'real_t') AS agent_down;
SELECT clock_timestamp() - :'t0'::timestamptz < interval '3 s' AS failed_promptly;
RESET datalake_fdw.agent_address;
