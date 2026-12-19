-- The calls of the metadata engine contract, made to the real datalake agent
-- DATALAKE_TEST_AGENT_ENDPOINT names.  The agent has no catalog of its own, so
-- it cannot find a table by name, and must refuse each call as not
-- implemented -- in its own words, which is how this tells that refusal from
-- any other NOT_SUPPORTED, a version mismatch for one.  The answer names the
-- RPC that was refused: a drop loads the table first, to learn its UUID, so
-- what is refused there is LoadTable, and no DropTable is sent.  Anything else
-- shows the code and the full detail, and fails.
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS datalake_fdw;
CREATE EXTENSION IF NOT EXISTS datalake_fdw_test;
RESET client_min_messages;

\set ECHO none
\getenv endpoint DATALAKE_TEST_AGENT_ENDPOINT
SET datalake_fdw.agent_address = :'endpoint';
SELECT 'unimplemented_t_' || to_char(clock_timestamp(), 'YYYYMMDDHH24MISSUS') AS tbl \gset
\set ECHO all

CREATE FUNCTION pg_temp.call(op text, tbl text, purge boolean DEFAULT false)
	RETURNS text LANGUAGE plpgsql AS $$
DECLARE
	detail text;
BEGIN
	RETURN datalake_meta_call('agent', op, 'conformance_cat', 'conformance_ns',
							  tbl, purge => purge, report => true);
EXCEPTION WHEN OTHERS THEN
	GET STACKED DIAGNOSTICS detail = PG_EXCEPTION_DETAIL;
	IF SQLSTATE = '0A000' AND
		detail ~ '^[A-Za-z]+: \S+ is not implemented by this datalake agent' THEN
		RETURN substring(detail from '/([A-Za-z]+) is not implemented') ||
			' not implemented';
	END IF;
	RETURN SQLSTATE || ': ' || detail;
END
$$;

SELECT op, pg_temp.call(op, :'tbl', purge) AS answer
FROM (VALUES (1, 'exists', false), (2, 'load', false), (3, 'create', false),
			 (4, 'drop', false), (5, 'drop', true)) AS calls(n, op, purge)
ORDER BY n;

-- Nothing was refused on this side first: every call above was answered by
-- the agent, over the one channel.
SELECT datalake_agent_channels() AS channels;
