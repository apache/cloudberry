-- A build without gRPC still registers the agent engine, and every call to it
-- says why it cannot be made.
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS datalake_fdw;
CREATE EXTENSION IF NOT EXISTS datalake_fdw_test;
RESET client_min_messages;

SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 't') AS without_grpc;
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 't', report => true);
SELECT datalake_agent_channels() AS channels, datalake_agent_rpc_calls() AS rpcs;
