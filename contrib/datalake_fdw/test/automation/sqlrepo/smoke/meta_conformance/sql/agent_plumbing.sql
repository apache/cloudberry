-- The agent engine's plumbing: the handshake, the version check, how an
-- agent's errors reach the user, deadlines, cancels, an agent that is down,
-- and TCP with a bearer token.  The agents here are the test agents that
-- test/fake_agent/fake_agents.sh starts, one per behaviour, under
-- /tmp/dl_fake_agent.
-- An internal error names the source line that raised it, which moves as
-- that file changes.
-- start_matchsubs
-- m/ \(dl_err\.c:\d+\)$/
-- s/ \(dl_err\.c:\d+\)$//
-- end_matchsubs
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS datalake_fdw;
CREATE EXTENSION IF NOT EXISTS datalake_fdw_test;
RESET client_min_messages;

SET datalake_fdw.agent_address = 'unix:///tmp/dl_fake_agent/main.sock';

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

-- What a scan node's EXPLAIN ANALYZE will show for the same calls.
SELECT datalake_agent_rpc_explain(:calls_before);

-- A drop names the table by the UUID the agent gave it, so it loads first.
SELECT datalake_meta_call('agent', 'create', 'c', 'ns', 'plumbing_t') AS created;
SELECT datalake_agent_rpc_calls() AS calls_before \gset
SELECT datalake_meta_call('agent', 'drop', 'c', 'ns', 'plumbing_t') AS dropped;
SELECT datalake_agent_rpc_calls() - :calls_before AS rpcs_for_drop;

--
-- An agent's error reaches the user with what the agent said about it: its
-- message, its correlation id, its error class and its business code.
--
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 'plumbing_missing', report => true);
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 'fail_denied', report => true);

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
-- A scan's plan comes as a stream of batches, each of which says which
-- layout of fragment.proto it is in.  One in a layout this client does not
-- read is refused, and so is a data file that names one of its batch's
-- delete files twice.
--
SELECT datalake_meta_call('agent', 'plan', 'c', 'ns', 'plan_t',
	options => ARRAY['metadata_location=file:///fake/plan_t/metadata/00000.metadata.json'])
	AS planned;
SELECT datalake_meta_call('agent', 'plan', 'c', 'ns', 'plan_contract_2',
	options => ARRAY['metadata_location=file:///fake/plan_contract_2/metadata/00000.metadata.json'],
	report => true);
SELECT datalake_meta_call('agent', 'plan', 'c', 'ns', 'plan_repeated_delete',
	options => ARRAY['metadata_location=file:///fake/plan_repeated_delete/metadata/00000.metadata.json'],
	report => true);

--
-- Deadline: a call the agent never answers fails once the deadline passes,
-- and the agent sees it go.
--
SET datalake_fdw.agent_timeout = '300ms';
SELECT clock_timestamp() AS t0 \gset
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 'slow', report => true);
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
			  '> /tmp/dl_fake_agent/fds_before') \gexec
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
			  '> /tmp/dl_fake_agent/fds_after') \gexec
\set ECHO all
SELECT pg_read_file('/tmp/dl_fake_agent/fds_after')::int -
	   pg_read_file('/tmp/dl_fake_agent/fds_before')::int AS fds_gained;
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t') AS after_cancels;
SELECT datalake_agent_channels() AS channels;

--
-- An agent that is down: a clear error at once, not after the deadline, and
-- the transaction it happened in rolls back.
--
SET datalake_fdw.agent_address = 'unix:///tmp/dl_fake_agent/no_agent_here.sock';
SELECT clock_timestamp() AS t0 \gset
BEGIN;
CREATE TABLE plumbing_marker (i int);
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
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
SET datalake_fdw.agent_address = 'unix:///tmp/dl_fake_agent/newer_minimum.sock';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
-- A different major version, newer and older.
SET datalake_fdw.agent_address = 'unix:///tmp/dl_fake_agent/major2.sock';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
SET datalake_fdw.agent_address = 'unix:///tmp/dl_fake_agent/older_server.sock';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
-- The agent's own refusal, from an agent whose health answer said nothing
-- about versions.
SET datalake_fdw.agent_address = 'unix:///tmp/dl_fake_agent/refuses_client.sock';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
\set VERBOSITY sqlstate
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
\set VERBOSITY default
-- Health is exempt from the version check, so an agent may leave the versions
-- off its health answer; they are checked on the first business answer.
SET datalake_fdw.agent_address = 'unix:///tmp/dl_fake_agent/no_health_versions.sock';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t') AS versions_from_reply;

-- An agent that is up but not serving the catalog: asked again until the
-- deadline is near, then reported.
SET datalake_fdw.agent_address = 'unix:///tmp/dl_fake_agent/not_serving.sock';
SET datalake_fdw.agent_timeout = '500ms';
SELECT clock_timestamp() AS t0 \gset
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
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
SET datalake_fdw.agent_address = 'unix:///tmp/dl_fake_agent/starting.sock';
SELECT datalake_agent_rpc_calls() AS calls_before \gset
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t') AS once_started;
SELECT datalake_agent_rpc_calls() - :calls_before AS rpcs_while_starting;
-- The gate refuses the call twice and serves the third try: four RPCs with
-- the handshake.
SET datalake_fdw.agent_address = 'unix:///tmp/dl_fake_agent/gate.sock';
SELECT datalake_agent_rpc_calls() AS calls_before \gset
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t') AS once_ready;
SELECT datalake_agent_rpc_calls() - :calls_before AS rpcs_through_the_gate;
-- A gate that stays closed: the call is reported once the deadline is near,
-- and the channel to the agent, which was reached, is kept.
SET datalake_fdw.agent_address = 'unix:///tmp/dl_fake_agent/gate_closed.sock';
SET datalake_fdw.agent_timeout = '500ms';
SELECT datalake_agent_channels() AS channels_before \gset
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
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
SET datalake_fdw.agent_address = 'unix:///tmp/dl_fake_agent/unimplemented.sock';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
\set VERBOSITY sqlstate
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
\set VERBOSITY default

--
-- TCP: TLS and a bearer token, both required.
--
SET datalake_fdw.agent_address = '127.0.0.1:39151';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
-- A token file anyone can read is not a credential.
SET datalake_fdw.agent_token_file = '/tmp/dl_fake_agent/token_open';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
SET datalake_fdw.agent_token_file = '/tmp/dl_fake_agent/token';
SET datalake_fdw.agent_tls_ca_file = '/tmp/dl_fake_agent/cert.pem';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t') AS over_tcp;
SET datalake_fdw.agent_token_file = '/tmp/dl_fake_agent/token_wrong';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
-- A CA file that cannot be read is said so, not taken as no CA.
RESET datalake_fdw.agent_token_file;
SET datalake_fdw.agent_token_file = '/tmp/dl_fake_agent/token';
SET datalake_fdw.agent_address = 'localhost:39151';
SET datalake_fdw.agent_tls_ca_file = '/tmp/dl_fake_agent/no_such_ca.pem';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 'plumbing_t', report => true);
RESET datalake_fdw.agent_tls_ca_file;
RESET datalake_fdw.agent_token_file;
RESET datalake_fdw.agent_address;
