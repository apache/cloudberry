-- The table lifecycle against a real datalake agent, by metadata location.
--
-- The conformance body names a table by name alone, and finding a table's
-- current version by name is a catalog's job: the agent has none, so it
-- answers those calls NOT_SUPPORTED, which is meta_conformance_agent's _1
-- outcome.  The pointer to a Builtin table's current version lives on the
-- coordinator (the Builtin catalog), which sends the agent the exact version
-- it means as the metadata_location option.  This file sends it the same
-- way, with the volume's options, to check what the agent does with it.
--
-- So the semantics are a location's, not a name's.  A drop without purge
-- leaves the files where they are -- forgetting the table is the pointer
-- holder's job -- and the version still exists afterwards.  A purge removes
-- what the version reaches.
--
-- It runs where DATALAKE_TEST_AGENT_ENDPOINT names the agent and
-- DATALAKE_TEST_S3_* names the S3 service it stores into.  Each run works
-- under a prefix of its own, and purges what it created.
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS datalake_fdw;
CREATE EXTENSION IF NOT EXISTS datalake_fdw_test;
RESET client_min_messages;

-- Nothing below the next line is echoed until \set ECHO all: the options
-- carry the service's keys, and no expected output may hold them.
\set ECHO none
\getenv endpoint DATALAKE_TEST_AGENT_ENDPOINT
\getenv s3_endpoint DATALAKE_TEST_S3_ENDPOINT
\getenv bucket DATALAKE_TEST_S3_BUCKET
\getenv access_key DATALAKE_TEST_S3_ACCESS_KEY
\getenv secret_key DATALAKE_TEST_S3_SECRET_KEY
\getenv region DATALAKE_TEST_S3_REGION
\getenv path_style DATALAKE_TEST_S3_PATH_STYLE
SET datalake_fdw.agent_address = :'endpoint';
SELECT format('s3://%s/datalake_agent_location/%s', :'bucket',
			  to_char(clock_timestamp(), 'YYYYMMDDHH24MISSUS')) AS base \gset
SELECT ARRAY['endpoint=' || :'s3_endpoint',
			 'region=' || coalesce(nullif(:'region', ''), 'us-east-1'),
			 'path_style_access=' || coalesce(nullif(:'path_style', ''), 'true'),
			 'access_key_id=' || :'access_key',
			 'secret_access_key=' || :'secret_key'] AS volume \gset
CREATE FUNCTION pg_temp.at(volume text[], location text) RETURNS text[]
	LANGUAGE sql AS $$ SELECT volume || ('metadata_location=' || location) $$;
SELECT :'base' || '/t1/metadata/00000-conformance.metadata.json' AS t1,
	   :'base' || '/t2/metadata/00000-conformance.metadata.json' AS t2 \gset
-- Wrong keys, with the same endpoint.
SELECT ARRAY['endpoint=' || :'s3_endpoint',
			 'region=' || coalesce(nullif(:'region', ''), 'us-east-1'),
			 'path_style_access=' || coalesce(nullif(:'path_style', ''), 'true'),
			 'access_key_id=' || :'access_key',
			 'secret_access_key=not-the-key'] AS wrong \gset
\set ECHO all

-- A version that is not there.
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 't1',
	options => pg_temp.at(:'volume', :'t1')) AS exists_before;
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 't1',
	options => pg_temp.at(:'volume', :'t1')) AS load_absent;
SELECT datalake_meta_call('agent', 'drop', 'c', 'ns', 't1',
	options => pg_temp.at(:'volume', :'t1')) AS drop_absent;

-- Created at that location, it is there and loads, and the location cannot
-- be created twice.
SELECT datalake_meta_call('agent', 'create', 'c', 'ns', 't1',
	options => pg_temp.at(:'volume', :'t1')) AS create_new;
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 't1',
	options => pg_temp.at(:'volume', :'t1')) AS exists_after_create;
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 't1',
	options => pg_temp.at(:'volume', :'t1')) AS load_created;
SELECT datalake_meta_call('agent', 'create', 'c', 'ns', 't1',
	options => pg_temp.at(:'volume', :'t1')) AS create_again;

-- A drop without purge leaves the version to whoever holds the pointer.
SELECT datalake_meta_call('agent', 'drop', 'c', 'ns', 't1',
	options => pg_temp.at(:'volume', :'t1')) AS drop_kept;
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 't1',
	options => pg_temp.at(:'volume', :'t1')) AS exists_after_drop;

-- A purge removes it.
SELECT datalake_meta_call('agent', 'drop', 'c', 'ns', 't1', purge => true,
	options => pg_temp.at(:'volume', :'t1')) AS drop_purge;
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 't1',
	options => pg_temp.at(:'volume', :'t1')) AS exists_after_purge;
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 't1',
	options => pg_temp.at(:'volume', :'t1')) AS load_purged;
SELECT datalake_meta_call('agent', 'drop', 'c', 'ns', 't1', purge => true,
	options => pg_temp.at(:'volume', :'t1')) AS drop_again;

-- What the agent refuses, and says why.
SELECT datalake_meta_call('agent', 'create', 'c', 'ns', 't2',
	options => pg_temp.at(:'wrong', :'t2')) AS wrong_keys;
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 't2',
	options => pg_temp.at(:'volume', :'t2') || 'no_such_option=1'::text) AS unknown_option;
SELECT datalake_meta_call('agent', 'load', 'c', 'ns', 't2',
	options => :'volume') AS by_name_only;
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 't2',
	options => pg_temp.at(:'volume', 'hdfs://nn/t2/metadata/00000-x.metadata.json')) AS other_scheme;
