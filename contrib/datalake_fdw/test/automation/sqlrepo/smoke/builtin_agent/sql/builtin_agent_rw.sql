-- Builtin tables written and read, against the real agent and an S3 service.
--
-- An INSERT writes Parquet files on the segments, and everything a transaction
-- writes to a table is committed as one new version of it; a scan reads the
-- files of the version that is current for the statement -- the
-- transaction's own, inside one that wrote.
-- What is checked here is what a user sees: the rows, the transaction rules
-- around them, and the files and versions left behind.  That another engine
-- reads the same table is checked by hand (see the commit that added this).
--
-- Runs where DATALAKE_TEST_AGENT_ENDPOINT and DATALAKE_TEST_S3_* are set, like
-- builtin_agent, under a prefix of its own.
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS datalake_fdw;
CREATE EXTENSION IF NOT EXISTS datalake_fdw_test;
DROP TABLE IF EXISTS dlrw_t, dlrw_types, dlrw_time, dlrw_big, dlrw_tx, dlrw_stub
  CASCADE;
DROP SERVER IF EXISTS dlrw_cat CASCADE;
DROP SERVER IF EXISTS dlrw_vol CASCADE;
DROP ROLE IF EXISTS dlrw_reader;
RESET client_min_messages;

-- The options carry the service's keys, which no expected output may hold.
\set ECHO none
\getenv endpoint DATALAKE_TEST_AGENT_ENDPOINT
\getenv s3_endpoint DATALAKE_TEST_S3_ENDPOINT
\getenv bucket DATALAKE_TEST_S3_BUCKET
\getenv access_key DATALAKE_TEST_S3_ACCESS_KEY
\getenv secret_key DATALAKE_TEST_S3_SECRET_KEY
\getenv region DATALAKE_TEST_S3_REGION
\getenv path_style DATALAKE_TEST_S3_PATH_STYLE
SET datalake_fdw.agent_address = :'endpoint';
SELECT format('s3://%s/datalake_builtin_agent_rw/%s', :'bucket',
			  to_char(clock_timestamp(), 'YYYYMMDDHH24MISSUS')) AS base \gset
SELECT coalesce(nullif(:'region', ''), 'us-east-1') AS region,
	   coalesce(nullif(:'path_style', ''), 'true') AS path_style \gset
CREATE SERVER dlrw_vol FOREIGN DATA WRAPPER iceberg_volume_fdw
  OPTIONS (base_path :'base', endpoint :'s3_endpoint', region :'region',
		   path_style_access :'path_style');
CREATE USER MAPPING FOR CURRENT_USER SERVER dlrw_vol
  OPTIONS (access_key_id :'access_key', secret_access_key :'secret_key');
SELECT ARRAY['endpoint=' || :'s3_endpoint', 'region=' || :'region',
			 'path_style_access=' || :'path_style',
			 'access_key_id=' || :'access_key',
			 'secret_access_key=' || :'secret_key'] AS volume \gset
-- How many data files a table has under its directory.
CREATE FUNCTION pg_temp.data_files(volume text[], base text, rel regclass)
	RETURNS bigint LANGUAGE sql AS $$
	  SELECT count(*) FROM datalake_storage_list(
		format('%s/public/%s_%s/data/', base, rel::text, rel::oid), volume)
	  WHERE datalake_storage_list LIKE '%.parquet'
	$$;
\set ECHO all

CREATE SERVER dlrw_cat FOREIGN DATA WRAPPER iceberg_catalog_fdw
  OPTIONS (type 'builtin');
-- The version a table is at: the number its metadata file starts with.
CREATE FUNCTION pg_temp.version(rel regclass) RETURNS int
  LANGUAGE sql AS $$
	SELECT substring(metadata_location from '/metadata/(\d+)-')::int
	FROM iceberg_builtin_heads() h WHERE h.relid = rel
  $$;

CREATE TABLE dlrw_t (id int, name text, ts timestamp, d date, f float8, b bool)
  USING iceberg WITH (catalog = 'dlrw_cat', volume = 'dlrw_vol', purge_on_drop = true);

-- A table nothing was written to has no rows.
SELECT * FROM dlrw_t;

-- Each INSERT is one new version.
INSERT INTO dlrw_t VALUES
  (1, 'one', '2026-01-01 10:00', '2026-01-01', 1.5, true),
  (2, 'two', '2026-01-02 11:00', '2026-01-02', 2.5, false),
  (3, NULL, NULL, NULL, NULL, NULL);
SELECT pg_temp.version('dlrw_t');
SELECT * FROM dlrw_t ORDER BY id;
INSERT INTO dlrw_t
  SELECT i, 'n' || i, '2026-01-01'::timestamp + i * interval '1 hour',
		 '2026-01-01'::date + i, i / 10.0, i % 2 = 0
  FROM generate_series(4, 1003) i;
SELECT pg_temp.version('dlrw_t');
SELECT count(*), sum(id), count(name), min(ts), max(d) FROM dlrw_t;

-- Only the columns used are read, and the conditions hold.
SELECT name FROM dlrw_t WHERE id = 500;
SELECT count(*) FROM dlrw_t WHERE b;

-- An INSERT that writes nothing leaves the version alone.
INSERT INTO dlrw_t SELECT * FROM dlrw_t WHERE id < 0;
SELECT pg_temp.version('dlrw_t');

-- RETURNING sees the row as it was written.
INSERT INTO dlrw_t (id, name) VALUES (2000, 'r1') RETURNING id, upper(name);

-- A plan that is kept reads the version current at each execution.
PREPARE dlrw_count AS SELECT count(*) FROM dlrw_t;
EXECUTE dlrw_count;
INSERT INTO dlrw_t (id) VALUES (3000);
EXECUTE dlrw_count;
DEALLOCATE dlrw_count;

-- The scan is the lake table's own.
EXPLAIN (COSTS OFF) SELECT name FROM dlrw_t WHERE id > 3;

-- Every type a lake table takes, through a data file and back.
CREATE TABLE dlrw_types (s int2, i int4, l int8, r float4, d float8,
						 v varchar, t text, by bytea, u uuid, tm time,
						 ts timestamp, tz timestamptz, dt date, b bool,
						 n numeric(5,2), wn numeric(38,10))
  USING iceberg WITH (catalog = 'dlrw_cat', volume = 'dlrw_vol', purge_on_drop = true);
INSERT INTO dlrw_types VALUES
  (-32768, 2147483647, -9223372036854775808, 1.25, -2.5e300, 'vc',
   repeat('x', 10000), '\xdeadbeef', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11',
   '23:59:59.999999', '1900-01-01 00:00:00.000001',
   '2026-06-30 12:00:00+08', '0001-01-01', true,
   -999.99, 9999999999999999999999999999.9999999999),
  (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
   NULL, NULL, NULL, NULL);
SET timezone = 'UTC';
SELECT s, i, l, r, d, v, length(t) AS t_len, by, u, tm, ts, tz, dt, b, n, wn
FROM dlrw_types ORDER BY s NULLS LAST;
RESET timezone;
-- A numeric is rounded to its column's scale on the way in, as any numeric
-- column does, and what no decimal holds is refused before anything is written.
INSERT INTO dlrw_types (s, n, wn) VALUES (1, 1.005, 0.00000000005);
SELECT n, wn FROM dlrw_types WHERE s = 1;
-- NaN is refused by the segment writing it, whose name the error carries, so
-- only the error's kind is shown.
DO $$
BEGIN
  INSERT INTO dlrw_types (s, n) VALUES (2, 'NaN');
EXCEPTION WHEN numeric_value_out_of_range THEN
  RAISE NOTICE 'NaN refused: numeric value out of range';
END
$$;
INSERT INTO dlrw_types (s, n) VALUES (2, 1000);
SELECT count(*) FROM dlrw_types;

-- PostgreSQL admits the time 24:00:00, which an Iceberg time cannot hold.  It
-- is refused before it is written, and refused when a data file holds it --
-- here one written in place of the table's own, which is removed first.  The
-- error comes from a segment, whose name it carries, so that part is cut off.
CREATE FUNCTION pg_temp.time_refused(statement text) RETURNS text
  LANGUAGE plpgsql AS $$
BEGIN
  EXECUTE statement;
  RETURN 'not refused';
EXCEPTION WHEN datetime_field_overflow THEN
  RETURN regexp_replace(SQLERRM, ' +\(seg[0-9]+ .*$', '');
END
$$;
SELECT pg_temp.time_refused($$INSERT INTO dlrw_types (s, tm) VALUES (3, '24:00:00')$$);
CREATE TABLE dlrw_time (id int, tm time)
  USING iceberg WITH (catalog = 'dlrw_cat', volume = 'dlrw_vol', purge_on_drop = true);
INSERT INTO dlrw_time VALUES (1, '23:59:59.999999');
SELECT * FROM dlrw_time;
\set ECHO none
SELECT format('%s/public/dlrw_time_%s/data/', :'base', 'dlrw_time'::regclass::oid) AS time_dir \gset
SELECT :'time_dir' || regexp_replace(f, '^.*/', '') AS time_file
FROM datalake_storage_list(:'time_dir', :'volume') f
WHERE f LIKE '%.parquet' \gset
SELECT datalake_storage_delete(:'time_file', :'volume') AS deleted \gset
SELECT datalake_parquet_write(:'time_file', $$SELECT 1 AS id, time '24:00:00' AS tm$$,
							  volume => 'dlrw_vol') AS rewritten \gset
\set ECHO all
SELECT pg_temp.time_refused('SELECT * FROM dlrw_time');

-- Transactions.  A rolled-back INSERT leaves nothing, and inside one that
-- wrote, every statement reads what the ones before it wrote.
CREATE TABLE dlrw_tx (id int, v text)
  USING iceberg WITH (catalog = 'dlrw_cat', volume = 'dlrw_vol', purge_on_drop = true);
BEGIN;
INSERT INTO dlrw_tx VALUES (1, 'a');
SELECT count(*) AS inside FROM dlrw_tx;
ROLLBACK;
SELECT count(*) AS after_rollback, pg_temp.version('dlrw_tx') AS version FROM dlrw_tx;
BEGIN;
INSERT INTO dlrw_tx VALUES (1, 'a');
INSERT INTO dlrw_tx VALUES (2, 'b');
SELECT * FROM dlrw_tx ORDER BY id;
COMMIT;
-- A savepoint rolled back undoes only its own INSERT.
BEGIN;
INSERT INTO dlrw_tx VALUES (3, 'c');
SAVEPOINT s;
INSERT INTO dlrw_tx VALUES (4, 'd');
ROLLBACK TO SAVEPOINT s;
INSERT INTO dlrw_tx VALUES (5, 'e');
COMMIT;
SELECT * FROM dlrw_tx ORDER BY id;
-- An INSERT that fails part way commits nothing -- here inside a
-- subtransaction, which the exception block rolls back.  The error names the
-- segment it came from, so only its kind is shown.  The table is at its second
-- version: one for each transaction that committed, whatever it held.
DO $$
BEGIN
  INSERT INTO dlrw_tx SELECT i, (1 / (i - 50))::text FROM generate_series(1, 100) i;
EXCEPTION WHEN division_by_zero THEN
  RAISE NOTICE 'the INSERT failed: division by zero';
END
$$;
SELECT count(*) AS after_failure, pg_temp.version('dlrw_tx') AS version FROM dlrw_tx;

-- A segment starts a new data file once one reaches the target size, so a
-- large INSERT leaves more files than there are segments.
CREATE TABLE dlrw_big (id int, payload text)
  USING iceberg WITH (catalog = 'dlrw_cat', volume = 'dlrw_vol', purge_on_drop = true);
SET iceberg.target_file_size = 1;
SET iceberg.batch_rows = 2000;
INSERT INTO dlrw_big
  SELECT i, md5(i::text) || md5((i + 1)::text) || md5((i + 2)::text)
  FROM generate_series(1, 200000) i;
RESET iceberg.target_file_size;
RESET iceberg.batch_rows;
SELECT count(*), count(DISTINCT id), sum(length(payload)) FROM dlrw_big;
\set ECHO none
SELECT pg_temp.data_files(:'volume', :'base', 'dlrw_big') >
	   (SELECT count(*) FROM gp_segment_configuration
		WHERE role = 'p' AND content >= 0) AS rolled_over;
\set ECHO all

-- The files are reached as the table's owner, so a role given the table but
-- not the volume reads and writes it.
SET client_min_messages = warning;
CREATE ROLE dlrw_reader;
RESET client_min_messages;
GRANT SELECT, INSERT ON dlrw_tx TO dlrw_reader;
SET ROLE dlrw_reader;
INSERT INTO dlrw_tx VALUES (6, 'f');
SELECT count(*) FROM dlrw_tx;
RESET ROLE;

-- What the table cannot do yet is refused before anything is written.
-- UPDATE and DELETE have a test of their own, builtin_agent_dml.
COPY dlrw_tx FROM stdin;
COPY dlrw_tx TO stdout;

-- Dropped with purge, the data files go with the versions.
CREATE TABLE dlrw_purge (a int)
  USING iceberg WITH (catalog = 'dlrw_cat', volume = 'dlrw_vol', purge_on_drop = true);
INSERT INTO dlrw_purge SELECT generate_series(1, 10);
\set ECHO none
SELECT 'dlrw_purge'::regclass::oid AS purge_oid \gset
-- Everything under the table's directory, data and metadata.
CREATE FUNCTION pg_temp.table_files(volume text[], base text, oid oid)
	RETURNS bigint LANGUAGE sql AS $$
	  SELECT count(*) FROM datalake_storage_list(format('%s/public/', base), volume)
	  WHERE datalake_storage_list LIKE format('%%/dlrw_purge_%s/%%', oid)
	$$;
SELECT pg_temp.table_files(:'volume', :'base', :'purge_oid') > 0 AS files_before_drop;
\set ECHO all
DROP TABLE dlrw_purge;
\set ECHO none
SELECT pg_temp.table_files(:'volume', :'base', :'purge_oid') AS files_after_drop;
\set ECHO all

-- A table the test stub engine created points at a version nobody wrote.
-- Reading it and writing it are refused before anything is asked of the
-- agent; a write is refused when its version is staged, at COMMIT.
CREATE TABLE dlrw_stub (a int)
  USING iceberg WITH (catalog = 'dlrw_cat', volume = 'dlrw_vol', purge_on_drop = true);
\set ECHO none
SELECT metadata_location AS stub_real, 'test-stub-engine:' || metadata_location AS stub_made
FROM iceberg_builtin_heads() WHERE relid = 'dlrw_stub'::regclass \gset
SELECT datalake_builtin_swap('dlrw_stub', :'stub_real', :'stub_made') AS swapped \gset
\set ECHO all
SELECT * FROM dlrw_stub;
INSERT INTO dlrw_stub VALUES (1);
\set ECHO none
SELECT datalake_builtin_swap('dlrw_stub', :'stub_made', :'stub_real') AS swapped \gset
\set ECHO all
DROP TABLE dlrw_stub;

SET client_min_messages = warning;
DROP TABLE dlrw_t, dlrw_types, dlrw_time, dlrw_tx, dlrw_big;
DROP ROLE dlrw_reader;
DROP SERVER dlrw_cat CASCADE;
DROP SERVER dlrw_vol CASCADE;
RESET client_min_messages;
