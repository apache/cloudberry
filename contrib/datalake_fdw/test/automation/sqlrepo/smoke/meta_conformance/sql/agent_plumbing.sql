-- The agent engine's plumbing: the handshake, the version check, how an
-- agent's errors reach the user, deadlines, cancels, an agent that is down,
-- and TCP with a bearer token.  The agents here are the test agents that
-- test/fake_agent/fake_agents.sh starts, one per behaviour, in the directory
-- FAKE_AGENT_RUN_DIR names, the TCP one on port FAKE_AGENT_TCP_PORT.
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS datalake_fdw;
CREATE EXTENSION IF NOT EXISTS datalake_fdw_test;
RESET client_min_messages;

\set ECHO none
\getenv run_dir FAKE_AGENT_RUN_DIR
\getenv tcp_port FAKE_AGENT_TCP_PORT
SELECT 'unix://' || :'run_dir' || '/main.sock' AS sock_main,
	   'unix://' || :'run_dir' || '/no_agent_here.sock' AS sock_no_agent_here,
	   'unix://' || :'run_dir' || '/newer_minimum.sock' AS sock_newer_minimum,
	   'unix://' || :'run_dir' || '/major2.sock' AS sock_major2,
	   'unix://' || :'run_dir' || '/older_server.sock' AS sock_older_server,
	   'unix://' || :'run_dir' || '/refuses_client.sock' AS sock_refuses_client,
	   'unix://' || :'run_dir' || '/no_health_versions.sock' AS sock_no_health_versions,
	   'unix://' || :'run_dir' || '/not_serving.sock' AS sock_not_serving,
	   'unix://' || :'run_dir' || '/starting.sock' AS sock_starting,
	   'unix://' || :'run_dir' || '/gate.sock' AS sock_gate,
	   'unix://' || :'run_dir' || '/gate_closed.sock' AS sock_gate_closed,
	   'unix://' || :'run_dir' || '/unimplemented.sock' AS sock_unimplemented,
	   '127.0.0.1:' || :'tcp_port' AS tcp_by_address,
	   'localhost:' || :'tcp_port' AS tcp_by_name,
	   :'run_dir' || '/token' AS token,
	   :'run_dir' || '/token_open' AS token_open,
	   :'run_dir' || '/token_wrong' AS token_wrong,
	   :'run_dir' || '/cert.pem' AS cert,
	   :'run_dir' || '/no_such_ca.pem' AS no_such_ca \gset
\set ECHO all

-- An error that names a path under the run's directory is shown with
-- $RUN_DIR in its place, since the directory is a different one each run.
CREATE FUNCTION pg_temp.report(op text, tbl text, run_dir text) RETURNS text
	LANGUAGE plpgsql AS $$
DECLARE
	state text;
	message text;
	detail text;
BEGIN
	RETURN datalake_meta_call('agent', op, 'c', 'ns', tbl, report => true);
EXCEPTION WHEN OTHERS THEN
	GET STACKED DIAGNOSTICS state = RETURNED_SQLSTATE, message = MESSAGE_TEXT,
		detail = PG_EXCEPTION_DETAIL;
	RAISE EXCEPTION USING ERRCODE = state, MESSAGE = message,
		DETAIL = replace(detail, run_dir, '$RUN_DIR');
END
$$;
\set SHOW_CONTEXT never

SET datalake_fdw.agent_address = :'sock_main';

--
-- The handshake happens once per channel: the first call is a health check
-- and then the call itself, every later one is just the call.
--
SELECT datalake_agent_rpc_calls() AS calls_before \gset
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t') AS first_call;
SELECT datalake_agent_rpc_calls() - :calls_before AS rpcs_first_call;
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t') AS second_call;
SELECT datalake_agent_rpc_calls() - :calls_before AS rpcs_after_second;
SELECT datalake_agent_channels() AS channels;

-- What agent_rpc_explain() adds to a scan node's EXPLAIN ANALYZE for the
-- same calls.  No scan node calls it yet.
SELECT datalake_agent_rpc_explain(:calls_before);

-- A drop names the table by the UUID the agent gave it, so it loads first.
SELECT datalake_meta_call('agent', 'create', 'c', 'ns', 'plumbing_t') AS created;
SELECT datalake_agent_rpc_calls() AS calls_before \gset
SELECT datalake_meta_call('agent', 'drop', 'c', 'ns', 'plumbing_t') AS dropped;
SELECT datalake_agent_rpc_calls() - :calls_before AS rpcs_for_drop;

--
-- An agent's error reaches the user with what the agent said about it: its
-- message, its error class, its business code and its correlation id.
--
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 'plumbing_missing', report => true);
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 'fail_denied', report => true);
-- A message longer than is kept is cut at a whole character, and the
-- correlation id, kept apart from the message, survives the cut.
CREATE FUNCTION pg_temp.detail_of(tbl text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
	detail text;
BEGIN
	PERFORM datalake_meta_call('agent', 'load', 'c', 'ns', tbl, report => true);
	RETURN NULL;
EXCEPTION WHEN OTHERS THEN
	GET STACKED DIAGNOSTICS detail = PG_EXCEPTION_DETAIL;
	RETURN detail;
END
$$;
SELECT octet_length(d) < 1200 AS cut,
	   CASE WHEN getdatabaseencoding() = 'UTF8'
			THEN convert_from(convert_to(d, 'UTF8'), 'UTF8') = d
			ELSE true END AS whole_characters,
	   d LIKE '%(CatalogException, code %, correlation id fake-correlation-1)' AS id_kept
FROM pg_temp.detail_of('fail_long') AS d;

-- And with the SQLSTATE its business code calls for.  A lost race is a
-- serialization failure, which clients know to retry.
\set VERBOSITY sqlstate
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 'fail_conflict', report => true);
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 'plumbing_missing', report => true);
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 'fail_detail', report => true);
\set VERBOSITY default
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 'fail_detail') AS internal_with_detail;
-- Without an ErrorDetail, the gRPC status is all there is.
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 'fail_plain') AS internal_status_only;

--
-- Deadline: a call the agent never answers fails once the deadline passes,
-- and the agent sees it go.
--
SET datalake_fdw.agent_timeout = '300ms';
SELECT clock_timestamp() AS t0 \gset
SELECT pg_temp.report('load', 'slow', :'run_dir');
SELECT clock_timestamp() - :'t0'::timestamptz BETWEEN interval '250 ms' AND interval '3 s'
	AS failed_at_deadline;
RESET datalake_fdw.agent_timeout;

--
-- Cancel: a call in flight gives way to a cancel at once, reported as the
-- cancel, and the channel survives it -- the next call on it works, and
-- repeated cancels leave no descriptor behind.
--
SET statement_timeout = '300ms';
SELECT clock_timestamp() AS t0 \gset
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 'slow');
RESET statement_timeout;
SELECT clock_timestamp() - :'t0'::timestamptz < interval '3 s' AS cancelled_promptly;
-- Counted from here, once the first cancel has set up whatever is set up
-- lazily.  Only sockets and gRPC's event descriptors are counted: the
-- server opens relation files as it needs them, which says nothing about the
-- channel.  The count is written by the shell and read back, so the backend's
-- process id, which it needs, never reaches the output.
\set ECHO none
SELECT format('COPY (SELECT 1) TO PROGRAM %L',
			  'ls -l /proc/' || pg_backend_pid() || '/fd | grep -c -E "socket|anon_inode" '
			  '> ' || :'run_dir' || '/fds_before') \gexec
\set ECHO all
SET statement_timeout = '100ms';
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 'slow');
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 'slow');
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 'slow');
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 'slow');
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 'slow');
RESET statement_timeout;
\set ECHO none
SELECT format('COPY (SELECT 1) TO PROGRAM %L',
			  'ls -l /proc/' || pg_backend_pid() || '/fd | grep -c -E "socket|anon_inode" '
			  '> ' || :'run_dir' || '/fds_after') \gexec
\set ECHO all
SELECT pg_read_file(:'run_dir' || '/fds_after')::int -
	   pg_read_file(:'run_dir' || '/fds_before')::int AS fds_gained;
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t') AS after_cancels;
SELECT datalake_agent_channels() AS channels;

--
-- An agent that is down: a clear error at once, not after the deadline, and
-- the transaction it happened in rolls back.  Its socket is not there, and
-- nothing is connected to by that name.
--
SET datalake_fdw.agent_address = :'sock_no_agent_here';
SELECT clock_timestamp() AS t0 \gset
BEGIN;
CREATE TABLE plumbing_marker (i int);
SELECT pg_temp.report('exists', 'plumbing_t', :'run_dir');
ROLLBACK;
SELECT clock_timestamp() - :'t0'::timestamptz < interval '3 s' AS failed_promptly;
SELECT to_regclass('plumbing_marker') IS NULL AS rolled_back;
\set VERBOSITY sqlstate
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
\set VERBOSITY default
-- Still the one channel, to the agent that answered: a failed connection is
-- not kept.
SELECT datalake_agent_channels() AS channels;

--
-- Versions.  Each refusal names both versions.
--
-- An agent that wants a newer client.
SET datalake_fdw.agent_address = :'sock_newer_minimum';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
-- A different major version, newer and older.
SET datalake_fdw.agent_address = :'sock_major2';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
SET datalake_fdw.agent_address = :'sock_older_server';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
-- The agent's own refusal, from an agent whose health answer said nothing
-- about versions.
SET datalake_fdw.agent_address = :'sock_refuses_client';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
\set VERBOSITY sqlstate
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
\set VERBOSITY default
-- Health is exempt from the version check, so an agent may leave the versions
-- off its health answer; they are checked on the first business answer.
-- Until then nothing that creates or drops a table is sent: the agent would
-- apply it, and then answer in a version this client might refuse.
SET datalake_fdw.agent_address = :'sock_no_health_versions';
SELECT pg_temp.report('create', 'plumbing_t', :'run_dir');
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t') AS versions_from_reply;
SELECT datalake_meta_call('agent', 'create', 'c', 'ns', 'plumbing_t') AS created_once_known;
SELECT datalake_meta_call('agent', 'drop', 'c', 'ns', 'plumbing_t') AS dropped;

-- An agent that is up but not serving the catalog: asked again until the
-- deadline is near, then reported.
SET datalake_fdw.agent_address = :'sock_not_serving';
SET datalake_fdw.agent_timeout = '500ms';
SELECT clock_timestamp() AS t0 \gset
SELECT pg_temp.report('exists', 'plumbing_t', :'run_dir');
SELECT clock_timestamp() - :'t0'::timestamptz BETWEEN interval '250 ms' AND interval '3 s'
	AS waited_for_it;
RESET datalake_fdw.agent_timeout;

--
-- An agent that is still starting.  Its health service answers NOT_SERVING
-- and its readiness gate refuses a business call it has not run; either is
-- asked again every 200 ms within the call's deadline.
--
-- Two health checks find it starting and the third finds it ready: four RPCs
-- with the call itself.
SET datalake_fdw.agent_address = :'sock_starting';
SELECT datalake_agent_rpc_calls() AS calls_before \gset
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t') AS once_started;
SELECT datalake_agent_rpc_calls() - :calls_before AS rpcs_while_starting;
-- The gate refuses the call twice and serves the third try: four RPCs with
-- the handshake.
SET datalake_fdw.agent_address = :'sock_gate';
SELECT datalake_agent_rpc_calls() AS calls_before \gset
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t') AS once_ready;
SELECT datalake_agent_rpc_calls() - :calls_before AS rpcs_through_the_gate;
-- A gate that stays closed: the call is reported once the deadline is near,
-- and the channel to the agent, which was reached, is kept.
SET datalake_fdw.agent_address = :'sock_gate_closed';
SET datalake_fdw.agent_timeout = '500ms';
SELECT datalake_agent_channels() AS channels_before \gset
SELECT pg_temp.report('exists', 'plumbing_t', :'run_dir');
SELECT datalake_agent_channels() - :channels_before AS channels_kept;
-- A cancel is felt while waiting to try again.
SET datalake_fdw.agent_timeout = '5s';
SET statement_timeout = '300ms';
SELECT clock_timestamp() AS t0 \gset
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t');
RESET statement_timeout;
SELECT clock_timestamp() - :'t0'::timestamptz < interval '3 s' AS cancelled_promptly;
RESET datalake_fdw.agent_timeout;

-- An agent that does not carry an operation yet.
SET datalake_fdw.agent_address = :'sock_unimplemented';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
\set VERBOSITY sqlstate
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
\set VERBOSITY default

--
-- TCP: TLS and a bearer token, both required.
--
SET datalake_fdw.agent_address = :'tcp_by_address';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
-- A token file anyone can read is not a credential.
SET datalake_fdw.agent_token_file = :'token_open';
SELECT pg_temp.report('exists', 'plumbing_t', :'run_dir');
SET datalake_fdw.agent_token_file = :'token';
SET datalake_fdw.agent_tls_ca_file = :'cert';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t') AS over_tcp;
SET datalake_fdw.agent_token_file = :'token_wrong';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
-- A CA file that cannot be read is said so, not taken as no CA.
RESET datalake_fdw.agent_token_file;
SET datalake_fdw.agent_token_file = :'token';
SET datalake_fdw.agent_address = :'tcp_by_name';
SET datalake_fdw.agent_tls_ca_file = :'no_such_ca';
SELECT pg_temp.report('exists', 'plumbing_t', :'run_dir');
RESET datalake_fdw.agent_tls_ca_file;
RESET datalake_fdw.agent_token_file;
RESET datalake_fdw.agent_address;
