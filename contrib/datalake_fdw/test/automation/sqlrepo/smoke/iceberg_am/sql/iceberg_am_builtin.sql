-- Tables of a Builtin catalog: the coordinator keeps each one's current
-- version, and the engine is told where the table is rather than what it is
-- called.  Run against the stub engine, which answers a request by location
-- the way the agent does, so what is checked here is the pointer: where it
-- comes from, that it commits and rolls back with the transaction, and that a
-- swap is refused once its base is no longer current.
--
-- A table's directory ends in its OID, which differs from run to run, so
-- locations are compared against what they should be rather than printed.

SET client_min_messages = warning;
DROP TABLE IF EXISTS dlb_t, dlb_keep, dlb_purge, dlb_real, dlb_hive, "dlb Odd/..Name"
  CASCADE;
DROP SERVER IF EXISTS dlb_cat CASCADE;
DROP SERVER IF EXISTS dlb_hive_cat CASCADE;
DROP SERVER IF EXISTS dlb_vol CASCADE;
DROP SERVER IF EXISTS dlb_file_vol CASCADE;
CREATE EXTENSION IF NOT EXISTS datalake_fdw;
CREATE EXTENSION IF NOT EXISTS datalake_fdw_test;
RESET client_min_messages;

CREATE SERVER dlb_cat
  FOREIGN DATA WRAPPER iceberg_catalog_fdw
  OPTIONS (type 'builtin');
CREATE SERVER dlb_hive_cat
  FOREIGN DATA WRAPPER iceberg_catalog_fdw
  OPTIONS (type 'hive', uri 'thrift://fake:9083');
CREATE SERVER dlb_vol
  FOREIGN DATA WRAPPER iceberg_volume_fdw
  OPTIONS (base_path 's3://dlb-bucket/prefix/', endpoint 'http://fake:9000');

-- What a table's first version should be: the stub's mark, the volume's
-- base path, the schema, the table and its OID, then the engine's first
-- metadata file.
CREATE FUNCTION pg_temp.first_version(rel regclass, dir text) RETURNS text
  LANGUAGE sql AS $$
    SELECT format('test-stub-engine:s3://dlb-bucket/prefix/%s_%s/metadata/00000-stub.metadata.json',
                  dir, rel::oid)
  $$;
CREATE FUNCTION pg_temp.head(rel regclass) RETURNS text
  LANGUAGE sql AS $$
    SELECT metadata_location FROM iceberg_builtin_heads() h WHERE h.relid = rel
  $$;

-- Created by location, and the version the engine wrote is the HEAD.
CREATE TABLE dlb_t (a int, b text)
  USING iceberg WITH (catalog = 'dlb_cat', volume = 'dlb_vol');
SELECT pg_temp.head('dlb_t') = pg_temp.first_version('dlb_t', 'public/dlb_t')
  AS head_is_first_version;
SELECT table_uuid FROM iceberg_builtin_heads() WHERE relid = 'dlb_t'::regclass;

-- The first version has no snapshot, so a scan of it plans no files.
SELECT * FROM dlb_t;
-- The stub cannot stage an append, so an INSERT is refused on the
-- coordinator before any segment has written a file; nor an update, so
-- UPDATE and DELETE are refused before the table's version is even locked.
INSERT INTO dlb_t VALUES (1, 'x');
UPDATE dlb_t SET b = 'y';
DELETE FROM dlb_t;

-- The rows are the coordinator's alone; the segments' copies stay empty.
SELECT count(*) AS rows_on_segments FROM gp_dist_random('iceberg_builtin_head');

-- A table of an external catalog is still created by name, and has no HEAD
-- here.
CREATE TABLE dlb_hive (a int)
  USING iceberg WITH (catalog = 'dlb_hive_cat', volume = 'dlb_vol');
SELECT pg_temp.head('dlb_hive') IS NULL AS hive_has_no_head;

-- A name is flattened into a path segment that cannot leave the volume.
CREATE TABLE "dlb Odd/..Name" (a int)
  USING iceberg WITH (catalog = 'dlb_cat', volume = 'dlb_vol');
SELECT pg_temp.head('"dlb Odd/..Name"') =
       pg_temp.first_version('"dlb Odd/..Name"', 'public/dlb_Odd___Name')
  AS odd_name_flattened;
DROP TABLE "dlb Odd/..Name";

-- A file:// volume cannot hold a Builtin table yet: refused before the engine
-- is asked to write anything.  The volume is not refused, and a table of
-- another catalog type is still created on it.
CREATE SERVER dlb_file_vol
  FOREIGN DATA WRAPPER iceberg_volume_fdw
  OPTIONS (base_path 'file:///tmp/dlb_file_vol');
CREATE TABLE dlb_file (a int)
  USING iceberg WITH (catalog = 'dlb_cat', volume = 'dlb_file_vol');
CREATE TABLE dlb_file (a int)
  USING iceberg WITH (catalog = 'dlb_hive_cat', volume = 'dlb_file_vol');
DROP TABLE dlb_file;
DROP SERVER dlb_file_vol;

-- A CREATE that rolls back leaves no HEAD behind.
BEGIN;
CREATE TABLE dlb_gone (a int)
  USING iceberg WITH (catalog = 'dlb_cat', volume = 'dlb_vol');
SELECT 'dlb_gone'::regclass::oid AS gone_oid \gset
SELECT pg_temp.head('dlb_gone') IS NOT NULL AS head_inside;
ROLLBACK;
SELECT count(*) AS heads_after_rollback
FROM iceberg_builtin_heads() WHERE relid::oid = :gone_oid;

-- Swapping the pointer.  A base that is not the HEAD is refused.
SELECT pg_temp.head('dlb_t') AS v0 \gset
SELECT datalake_builtin_swap('dlb_t', 's3://elsewhere/v0.metadata.json',
                             's3://dlb-bucket/v1.metadata.json');

-- A swap that rolls back leaves the HEAD where it was.
BEGIN;
SELECT datalake_builtin_swap('dlb_t', :'v0', 's3://dlb-bucket/v1.metadata.json');
SELECT pg_temp.head('dlb_t') AS head_inside;
ROLLBACK;
SELECT pg_temp.head('dlb_t') = :'v0' AS unchanged_after_rollback;

-- Within a transaction each swap starts from the one before, and a savepoint
-- rolled back undoes only its own.
BEGIN;
SELECT datalake_builtin_swap('dlb_t', :'v0', 's3://dlb-bucket/v1.metadata.json');
SAVEPOINT s;
SELECT datalake_builtin_swap('dlb_t', 's3://dlb-bucket/v1.metadata.json',
                             's3://dlb-bucket/v2.metadata.json');
ROLLBACK TO SAVEPOINT s;
SELECT pg_temp.head('dlb_t') AS head_after_savepoint;
SELECT datalake_builtin_swap('dlb_t', 's3://dlb-bucket/v1.metadata.json',
                             's3://dlb-bucket/v3.metadata.json');
COMMIT;
SELECT pg_temp.head('dlb_t') AS head_committed;
-- None of those versions carries the stub's mark, so the table now stands
-- for a real one, which the stub does not answer for: a scan is refused.
SELECT * FROM dlb_t;

-- Only a Builtin table has a pointer to swap.
SELECT datalake_builtin_swap('dlb_hive', 'a', 'b');

-- The stub answers only for a table it created, whose every version carries
-- its mark.  One whose HEAD has moved to an unmarked version stands for a
-- real table: its purge is refused, which once the DROP has committed is a
-- warning.
CREATE TABLE dlb_real (a int)
  USING iceberg WITH (catalog = 'dlb_cat', volume = 'dlb_vol', purge_on_drop = true);
SELECT datalake_builtin_swap('dlb_real', pg_temp.head('dlb_real'),
                             's3://dlb-bucket/real/metadata/00001.metadata.json');
DROP TABLE dlb_real;

-- Dropping forgets the pointer.  Without purge the engine is not called: it
-- holds nothing for a table reached by location.
CREATE TABLE dlb_keep (a int)
  USING iceberg WITH (catalog = 'dlb_cat', volume = 'dlb_vol');
SELECT 'dlb_keep'::regclass::oid AS keep_oid \gset
DROP TABLE dlb_keep;
SELECT count(*) AS heads_after_drop
FROM iceberg_builtin_heads() WHERE relid::oid = :keep_oid;

-- With purge, the data goes once the DROP commits, and only then: the
-- notice comes from the commit.
CREATE TABLE dlb_purge (a int)
  USING iceberg WITH (catalog = 'dlb_cat', volume = 'dlb_vol', purge_on_drop = true);
BEGIN;
DROP TABLE dlb_purge;
SELECT 'dropped, not yet committed' AS state;
ROLLBACK;
SELECT pg_temp.head('dlb_purge') IS NOT NULL AS head_back_after_rollback;

BEGIN;
SAVEPOINT s;
DROP TABLE dlb_purge;
ROLLBACK TO SAVEPOINT s;
COMMIT;
SELECT pg_temp.head('dlb_purge') IS NOT NULL AS head_kept_after_savepoint;

BEGIN;
SAVEPOINT s;
DROP TABLE dlb_purge;
RELEASE SAVEPOINT s;
SELECT 'dropped in a released savepoint' AS state;
COMMIT;

-- Both kinds of table go with their servers.
SET client_min_messages = warning;
DROP SERVER dlb_cat CASCADE;
DROP SERVER dlb_hive_cat CASCADE;
DROP SERVER dlb_vol CASCADE;
RESET client_min_messages;
SELECT count(*) AS heads_left FROM iceberg_builtin_heads();
