-- Partitioned Builtin tables written and read, against the real agent and an
-- S3 service.
--
-- Each row's partition picks the data file it goes in, under a directory of
-- the partition's own; UPDATE and DELETE write their deletes in the partition
-- of the files they name.  What is checked is what a user sees -- the rows,
-- through every kind of change -- and where the files went.  That the
-- partitions are the ones other engines compute is checked by hand (see the
-- commit that added this), and the transforms by iceberg_am_partition.
--
-- Runs where DATALAKE_TEST_AGENT_ENDPOINT and DATALAKE_TEST_S3_* are set, like
-- builtin_agent_rw, under a prefix of its own.
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS datalake_fdw;
CREATE EXTENSION IF NOT EXISTS datalake_fdw_test;
DROP TABLE IF EXISTS dlpw_t, dlpw_wide, dlpw_trunc CASCADE;
DROP SERVER IF EXISTS dlpw_cat CASCADE;
DROP SERVER IF EXISTS dlpw_vol CASCADE;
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
SELECT format('s3://%s/datalake_builtin_agent_partition/%s', :'bucket',
			  to_char(clock_timestamp(), 'YYYYMMDDHH24MISSUS')) AS base \gset
SELECT coalesce(nullif(:'region', ''), 'us-east-1') AS region,
	   coalesce(nullif(:'path_style', ''), 'true') AS path_style \gset
CREATE SERVER dlpw_vol FOREIGN DATA WRAPPER iceberg_volume_fdw
  OPTIONS (base_path :'base', endpoint :'s3_endpoint', region :'region',
		   path_style_access :'path_style');
CREATE USER MAPPING FOR CURRENT_USER SERVER dlpw_vol
  OPTIONS (access_key_id :'access_key', secret_access_key :'secret_key');
SELECT ARRAY['endpoint=' || :'s3_endpoint', 'region=' || :'region',
			 'path_style_access=' || :'path_style',
			 'access_key_id=' || :'access_key',
			 'secret_access_key=' || :'secret_key'] AS volume \gset
-- The partition directories a table's data files are in.
CREATE FUNCTION pg_temp.partition_dirs(volume text[], base text, rel regclass)
	RETURNS SETOF text LANGUAGE sql AS $$
	  SELECT DISTINCT regexp_replace(f, '^.*/data/(.*)/[^/]*$', '\1')
	  FROM datalake_storage_list(
		format('%s/public/%s_%s/data/', base, rel::text, rel::oid), volume) f
	  WHERE f LIKE '%.parquet' AND f NOT LIKE '%-deletes.parquet'
	  ORDER BY 1
	$$;
\set ECHO all

CREATE SERVER dlpw_cat FOREIGN DATA WRAPPER iceberg_catalog_fdw
  OPTIONS (type 'builtin');
-- The version a table is at: the number its metadata file starts with.
CREATE FUNCTION pg_temp.version(rel regclass) RETURNS int
  LANGUAGE sql AS $$
	SELECT substring(metadata_location from '/metadata/(\d+)-')::int
	FROM iceberg_builtin_heads() h WHERE h.relid = rel
  $$;

CREATE TABLE dlpw_t (id int, region text, ts timestamptz, amount numeric(10,2))
  USING iceberg WITH (catalog = 'dlpw_cat', volume = 'dlpw_vol', purge_on_drop = true,
                      partition_by = 'region, day(ts), bucket(4, id)');

-- Rows of three regions over five days, in an order that visits every
-- partition again and again.
INSERT INTO dlpw_t
  SELECT i, (ARRAY['east', 'west', 'north'])[1 + i % 3],
         '2026-01-01 00:00:00+00'::timestamptz + (i % 5) * interval '1 day'
           + (i % 7) * interval '1 hour',
         i / 10.0
  FROM generate_series(1, 6000) i;
SELECT pg_temp.version('dlpw_t');
SELECT count(*), sum(id), sum(amount) FROM dlpw_t;
-- A day is a day in UTC, as Iceberg's day transform has it.
SELECT region, (ts AT TIME ZONE 'UTC')::date AS utc_day, count(*)
FROM dlpw_t GROUP BY 1, 2 ORDER BY 1, 2;
\set ECHO none
SELECT count(*) AS partition_dirs,
       count(*) FILTER (WHERE d ~ '^region=(east|west|north)/ts_day=2026-01-0[1-5]/id_bucket=[0-3]$')
         AS named_by_their_values
FROM pg_temp.partition_dirs(:'volume', :'base', 'dlpw_t') d;
\set ECHO all

-- A NULL is a partition of its own.
INSERT INTO dlpw_t VALUES (6001, NULL, NULL, NULL);
SELECT * FROM dlpw_t WHERE region IS NULL;

-- An UPDATE that moves rows to another partition, and one that does not.
UPDATE dlpw_t SET region = 'south' WHERE id % 10 = 0;
UPDATE dlpw_t SET amount = amount + 1 WHERE region = 'east' AND id % 4 = 1;
DELETE FROM dlpw_t WHERE id % 7 = 0;
SELECT region, count(*), sum(id), sum(amount) FROM dlpw_t GROUP BY 1 ORDER BY 1;
SELECT count(*), sum(i) FROM generate_series(1, 6001) i WHERE i % 7 <> 0;

-- Inside a transaction, rolled back.
BEGIN;
DELETE FROM dlpw_t WHERE region = 'west';
UPDATE dlpw_t SET region = 'west' WHERE region = 'north';
SELECT region, count(*) FROM dlpw_t GROUP BY 1 ORDER BY 1;
ROLLBACK;
SELECT region, count(*) FROM dlpw_t GROUP BY 1 ORDER BY 1;

-- More partitions than files a segment keeps open: the rows gather by
-- partition, so each partition still gets its rows in few files.
CREATE TABLE dlpw_wide (id int, payload text)
  USING iceberg WITH (catalog = 'dlpw_cat', volume = 'dlpw_vol', purge_on_drop = true,
                      partition_by = 'bucket(64, id)');
SET iceberg.max_open_files = 4;
INSERT INTO dlpw_wide SELECT i, md5(i::text) FROM generate_series(1, 20000) i;
RESET iceberg.max_open_files;
SELECT count(*), sum(id), count(DISTINCT payload) FROM dlpw_wide;
\set ECHO none
SELECT count(*) AS partition_dirs FROM pg_temp.partition_dirs(:'volume', :'base', 'dlpw_wide');
\set ECHO all
DELETE FROM dlpw_wide WHERE id % 3 = 0;
SELECT count(*), sum(id) FROM dlpw_wide;
SELECT count(*), sum(i) FROM generate_series(1, 20000) i WHERE i % 3 <> 0;

-- A value no partition can hold is refused when it is written.
CREATE TABLE dlpw_float (f float8)
  USING iceberg WITH (catalog = 'dlpw_cat', volume = 'dlpw_vol', purge_on_drop = true,
                      partition_by = 'f');
INSERT INTO dlpw_float VALUES (1.5), (0);
DO $$
BEGIN
  INSERT INTO dlpw_float VALUES ('NaN');
EXCEPTION WHEN data_exception THEN
  RAISE NOTICE 'NaN refused: data exception';
END
$$;
SELECT * FROM dlpw_float ORDER BY f;

-- So is an integer whose truncate its type cannot hold; a negative value goes
-- to the partition below it, which the directory names.  The error comes from
-- a segment, whose name it carries, so that part is cut off.
CREATE TABLE dlpw_trunc (i int)
  USING iceberg WITH (catalog = 'dlpw_cat', volume = 'dlpw_vol', purge_on_drop = true,
                      partition_by = 'truncate(10, i)');
INSERT INTO dlpw_trunc VALUES (-25), (25), (-2147483640);
DO $$
BEGIN
  INSERT INTO dlpw_trunc VALUES (-2147483648);
EXCEPTION WHEN numeric_value_out_of_range THEN
  RAISE NOTICE '%', regexp_replace(SQLERRM, ' +\(seg[0-9]+ .*$', '');
END
$$;
SELECT * FROM dlpw_trunc ORDER BY i;
\set ECHO none
SELECT d AS trunc_partition FROM pg_temp.partition_dirs(:'volume', :'base', 'dlpw_trunc') d;
\set ECHO all

SET client_min_messages = warning;
DROP TABLE dlpw_t, dlpw_wide, dlpw_float, dlpw_trunc;
DROP SERVER dlpw_cat CASCADE;
DROP SERVER dlpw_vol CASCADE;
RESET client_min_messages;
