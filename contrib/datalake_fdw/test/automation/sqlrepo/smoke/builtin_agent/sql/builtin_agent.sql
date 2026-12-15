-- Builtin tables end to end: DDL against a cluster that registered the real
-- agent, with only the agent and an S3 service behind it.
--
-- The rest of the suite runs on a cluster that registered the stub in the
-- agent's place, and checks the pointer; this checks what is under it.  The
-- agent writes each table's first version where the Builtin catalog says --
-- the volume's base path, the schema, the table and its OID -- and holds
-- nothing for it afterwards: dropping without purge leaves the files to
-- whoever else reads them, and a purge, which waits for the DROP to commit,
-- removes them.
--
-- It runs where DATALAKE_TEST_AGENT_ENDPOINT names the agent and
-- DATALAKE_TEST_S3_* names the S3 service it stores into.  Each run works
-- under a prefix of its own.
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS datalake_fdw;
CREATE EXTENSION IF NOT EXISTS datalake_fdw_test;
DROP TABLE IF EXISTS dlba_t, dlba_keep, dlba_purge, dlba_stub CASCADE;
DROP SERVER IF EXISTS dlba_cat CASCADE;
DROP SERVER IF EXISTS dlba_vol CASCADE;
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
SELECT format('s3://%s/datalake_builtin_agent/%s', :'bucket',
			  to_char(clock_timestamp(), 'YYYYMMDDHH24MISSUS')) AS base \gset
SELECT coalesce(nullif(:'region', ''), 'us-east-1') AS region,
	   coalesce(nullif(:'path_style', ''), 'true') AS path_style \gset
CREATE SERVER dlba_vol FOREIGN DATA WRAPPER iceberg_volume_fdw
  OPTIONS (base_path :'base', endpoint :'s3_endpoint', region :'region',
		   path_style_access :'path_style');
CREATE USER MAPPING FOR CURRENT_USER SERVER dlba_vol
  OPTIONS (access_key_id :'access_key', secret_access_key :'secret_key');
-- What the agent needs to look at a version directly, as the Builtin
-- catalog sends it.
SELECT ARRAY['endpoint=' || :'s3_endpoint', 'region=' || :'region',
			 'path_style_access=' || :'path_style',
			 'access_key_id=' || :'access_key',
			 'secret_access_key=' || :'secret_key'] AS volume \gset
CREATE FUNCTION pg_temp.exists_at(volume text[], location text) RETURNS text
	LANGUAGE sql AS $$
	  SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 't',
								options => volume || ('metadata_location=' || location))
	$$;
CREATE FUNCTION pg_temp.purge_at(volume text[], location text) RETURNS text
	LANGUAGE sql AS $$
	  SELECT datalake_meta_call('agent', 'drop', 'c', 'ns', 't', purge => true,
								options => volume || ('metadata_location=' || location))
	$$;
\set ECHO all

CREATE SERVER dlba_cat FOREIGN DATA WRAPPER iceberg_catalog_fdw
  OPTIONS (type 'builtin');
CREATE FUNCTION pg_temp.head(rel regclass) RETURNS text
  LANGUAGE sql AS $$
    SELECT metadata_location FROM iceberg_builtin_heads() h WHERE h.relid = rel
  $$;

-- The first version is where the Builtin catalog put the table, and the agent
-- says it is there.
CREATE TABLE dlba_t (a int, b text)
  USING iceberg WITH (catalog = 'dlba_cat', volume = 'dlba_vol');
SELECT pg_temp.head('dlba_t') LIKE
	   format('%s/public/dlba_t_%s/metadata/00000-%%.metadata.json',
			  :'base', 'dlba_t'::regclass::oid) AS head_under_the_table;
SELECT table_uuid ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
	   AS uuid_recorded
FROM iceberg_builtin_heads() WHERE relid = 'dlba_t'::regclass;
\set ECHO none
SELECT pg_temp.head('dlba_t') AS t_head \gset
SELECT pg_temp.exists_at(:'volume', :'t_head') AS t_exists;
\set ECHO all

-- A CREATE that rolls back leaves no pointer; the version it wrote stays in a
-- directory no later table uses.
BEGIN;
CREATE TABLE dlba_gone (a int)
  USING iceberg WITH (catalog = 'dlba_cat', volume = 'dlba_vol');
SELECT 'dlba_gone'::regclass::oid AS gone_oid, pg_temp.head('dlba_gone') AS gone_head \gset
ROLLBACK;
SELECT count(*) AS heads_after_rollback
FROM iceberg_builtin_heads() WHERE relid::oid = :gone_oid;
\set ECHO none
SELECT pg_temp.exists_at(:'volume', :'gone_head') AS orphan_exists;
SELECT pg_temp.purge_at(:'volume', :'gone_head') IS NOT NULL AS orphan_cleaned \gset
\set ECHO all

-- Dropped without purge, the files stay for whoever else reads them.
CREATE TABLE dlba_keep (a int)
  USING iceberg WITH (catalog = 'dlba_cat', volume = 'dlba_vol');
\set ECHO none
SELECT pg_temp.head('dlba_keep') AS keep_head \gset
\set ECHO all
DROP TABLE dlba_keep;
\set ECHO none
SELECT pg_temp.exists_at(:'volume', :'keep_head') AS kept_exists;
SELECT pg_temp.purge_at(:'volume', :'keep_head') IS NOT NULL AS keep_cleaned \gset
\set ECHO all

-- Dropped with purge: a DROP that rolls back keeps the files, and one that
-- commits removes them.
CREATE TABLE dlba_purge (a int)
  USING iceberg WITH (catalog = 'dlba_cat', volume = 'dlba_vol', purge_on_drop = true);
\set ECHO none
SELECT pg_temp.head('dlba_purge') AS purge_head \gset
\set ECHO all
BEGIN;
DROP TABLE dlba_purge;
ROLLBACK;
\set ECHO none
SELECT pg_temp.exists_at(:'volume', :'purge_head') AS exists_after_rolled_back_drop;
\set ECHO all
DROP TABLE dlba_purge;
\set ECHO none
SELECT pg_temp.exists_at(:'volume', :'purge_head') AS exists_after_drop;
\set ECHO all

-- A purge that fails after the commit is reported, and the DROP stands.
CREATE TABLE dlba_purge (a int)
  USING iceberg WITH (catalog = 'dlba_cat', volume = 'dlba_vol', purge_on_drop = true);
\set ECHO none
SELECT pg_temp.head('dlba_purge') AS purge_head \gset
ALTER USER MAPPING FOR CURRENT_USER SERVER dlba_vol
  OPTIONS (SET secret_access_key 'not-the-key');
\set ECHO all
-- Terse: the detail names the file, which is different on every run.
\set VERBOSITY terse
DROP TABLE dlba_purge;
\set VERBOSITY default
SELECT to_regclass('dlba_purge') IS NULL AS dropped;
\set ECHO none
ALTER USER MAPPING FOR CURRENT_USER SERVER dlba_vol
  OPTIONS (SET secret_access_key :'secret_key');
SELECT pg_temp.exists_at(:'volume', :'purge_head') AS exists_after_failed_purge;
SELECT pg_temp.purge_at(:'volume', :'purge_head') IS NOT NULL AS purge_cleaned \gset
SELECT pg_temp.purge_at(:'volume', :'t_head') IS NOT NULL AS t_cleaned \gset
\set ECHO all

-- A table the test stub engine created points at a version nobody wrote, and
-- the stub marks every location it invents.  Such a HEAD is refused before
-- anything is asked of the agent: here the purge after a DROP, which is
-- reported, and the DROP stands.
CREATE TABLE dlba_stub (a int)
  USING iceberg WITH (catalog = 'dlba_cat', volume = 'dlba_vol', purge_on_drop = true);
\set ECHO none
SELECT pg_temp.head('dlba_stub') AS stub_head \gset
SELECT datalake_builtin_swap('dlba_stub', :'stub_head',
	'test-stub-engine:' || :'base' || '/public/dlba_stub/metadata/00000-stub.metadata.json')
	AS swapped \gset
\set ECHO all
DROP TABLE dlba_stub;
SELECT to_regclass('dlba_stub') IS NULL AS dropped;
\set ECHO none
SELECT pg_temp.purge_at(:'volume', :'stub_head') IS NOT NULL AS stub_cleaned \gset
\set ECHO all

SET client_min_messages = warning;
DROP SERVER dlba_cat CASCADE;
DROP SERVER dlba_vol CASCADE;
RESET client_min_messages;

-- A database copied with CREATE DATABASE ... TEMPLATE gets the pointers of the
-- one it copies, but not the files they point at: the table stays the
-- database's that created it.  In the copy it cannot be read or written, nor
-- its version moved, and dropping it there removes the pointer and purges
-- nothing; the database that created it still has it, and its purge removes
-- the files.
SELECT current_database() AS regress_db \gset
SET client_min_messages = warning;
DROP DATABASE IF EXISTS dlba_copy;
DROP DATABASE IF EXISTS dlba_source;
RESET client_min_messages;
CREATE DATABASE dlba_source TEMPLATE template0;
\c dlba_source
SET client_min_messages = warning;
CREATE EXTENSION datalake_fdw;
CREATE EXTENSION datalake_fdw_test;
RESET client_min_messages;
\set ECHO none
SET datalake_fdw.agent_address = :'endpoint';
CREATE SERVER dlba_vol FOREIGN DATA WRAPPER iceberg_volume_fdw
  OPTIONS (base_path :'base', endpoint :'s3_endpoint', region :'region',
		   path_style_access :'path_style');
CREATE USER MAPPING FOR CURRENT_USER SERVER dlba_vol
  OPTIONS (access_key_id :'access_key', secret_access_key :'secret_key');
\set ECHO all
CREATE SERVER dlba_cat FOREIGN DATA WRAPPER iceberg_catalog_fdw
  OPTIONS (type 'builtin');
CREATE TABLE dlba_shared (a int)
  USING iceberg WITH (catalog = 'dlba_cat', volume = 'dlba_vol', purge_on_drop = true);
SELECT metadata_location AS shared_head, table_uuid AS shared_uuid
FROM iceberg_builtin_heads() WHERE relid = 'dlba_shared'::regclass \gset
\c :regress_db
CREATE DATABASE dlba_copy TEMPLATE dlba_source STRATEGY file_copy;
\c dlba_copy
SELECT relid, table_uuid = :'shared_uuid' AS same_table
FROM iceberg_builtin_heads();
SELECT datalake_builtin_swap('dlba_shared', :'shared_head', :'shared_head');
SELECT count(*) FROM dlba_shared;
INSERT INTO dlba_shared VALUES (1);
DROP TABLE dlba_shared;
SELECT count(*) AS heads_in_copy FROM iceberg_builtin_heads();
\c dlba_source
\set ECHO none
SET datalake_fdw.agent_address = :'endpoint';
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 't',
						  options => :'volume'::text[] || ('metadata_location=' || :'shared_head'))
	   AS exists_after_drop_in_copy;
\set ECHO all
DROP TABLE dlba_shared;
\set ECHO none
SELECT datalake_meta_call('agent', 'exists', 'c', 'ns', 't',
						  options => :'volume'::text[] || ('metadata_location=' || :'shared_head'))
	   AS exists_after_drop_in_source;
\set ECHO all
\c :regress_db
DROP DATABASE dlba_copy;
DROP DATABASE dlba_source;
