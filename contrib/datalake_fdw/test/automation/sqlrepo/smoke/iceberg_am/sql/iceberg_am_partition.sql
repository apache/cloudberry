-- Iceberg's hidden partitioning: the partition_by option, and the transforms
-- that put each row in its partition.  Run against the stub engine; writing
-- partitioned tables is builtin_agent_partition's.
--
-- The transforms have to agree with every other engine's to the bit, so they
-- are checked against values Iceberg's own code gives: the hashes of the
-- spec's appendix, through the bucket counts its Java library computes, and
-- the edges where a floor division or a character count would differ.

SET client_min_messages = warning;
DROP TABLE IF EXISTS dlpart_t, dlpart_quoted, dlpart_wide CASCADE;
DROP SERVER IF EXISTS dlpart_cat CASCADE;
DROP SERVER IF EXISTS dlpart_vol CASCADE;
CREATE EXTENSION IF NOT EXISTS datalake_fdw;
CREATE EXTENSION IF NOT EXISTS datalake_fdw_test;
RESET client_min_messages;

-- Each value, through each transform, as the single-value JSON a partition
-- holds; "iceberg" is what Iceberg's Java library gives for the same value.
SELECT transform, type, value,
       datalake_iceberg_transform(transform, value, type) AS ours,
       datalake_iceberg_transform(transform, value, type) = iceberg AS agrees
FROM (VALUES
  ('bucket[16]', 'int4', '34', '3'),
  ('bucket[16]', 'int8', '34', '3'),
  ('bucket[16]', 'int2', '34', '3'),
  ('bucket[16]', 'text', 'iceberg', '9'),
  ('bucket[1000]', 'date', '2017-11-16', '226'),
  ('bucket[1000]', 'time', '22:31:08', '659'),
  ('bucket[1000]', 'timestamp', '2017-11-16 22:31:08', '207'),
  ('bucket[1000]', 'timestamptz', '2017-11-16 14:31:08-08', '207'),
  ('bucket[1000]', 'numeric(9,2)', '14.20', '59'),
  ('bucket[1000]', 'uuid', 'f79c3e09-677c-4bbd-a479-3f349cb785e7', '340'),
  ('bucket[1000]', 'bytea', '\x00010203', '441'),
  ('truncate[10]', 'int4', '-1', '-10'),
  ('truncate[10]', 'int8', '-1', '-10'),
  ('truncate[10]', 'int4', '-25', '-30'),
  ('truncate[10]', 'int4', '-2147483640', '-2147483640'),
  ('truncate[1073741824]', 'int4', '-1', '-1073741824'),
  ('truncate[1073741824]', 'int4', '2147483647', '1073741824'),
  ('truncate[2000000000]', 'int8', '-1', '-2000000000'),
  ('truncate[50]', 'numeric(9,2)', '12.34', '"12.00"'),
  ('truncate[3]', 'text', 'ié€😀x', '"ié€"'),
  ('truncate[2]', 'bytea', '\x00ff01', '"00FF"'),
  ('year', 'date', '1969-12-31', '-1'),
  ('month', 'timestamp', '1969-12-31 23:59:59.999999', '-1'),
  ('day', 'timestamp', '1969-12-31 23:59:59.999999', '"1969-12-31"'),
  ('hour', 'timestamp', '1969-12-31 23:59:59.999999', '-1'),
  ('day', 'timestamptz', '2017-11-16 23:30:00-08', '"2017-11-17"'),
  ('identity', 'timestamp', '2017-11-16 22:31:08.000001', '"2017-11-16T22:31:08.000001"'),
  ('identity', 'timestamptz', '2017-11-16 22:31:08+00', '"2017-11-16T22:31:08+00:00"'),
  ('identity', 'time', '22:31:08.5', '"22:31:08.500000"'),
  ('identity', 'date', '2017-11-16', '"2017-11-16"'),
  ('identity', 'numeric(9,2)', '14.2', '"14.20"'),
  ('identity', 'bytea', '\x00ff0102', '"00FF0102"'),
  ('identity', 'float8', '0', '0.0'),
  ('identity', 'float8', '1.5', '1.5'),
  ('identity', 'bool', 'true', 'true')
) v (transform, type, value, iceberg);

-- What no partition can hold is refused, not turned into something else.
SELECT datalake_iceberg_transform('identity', 'NaN', 'float8');
SELECT datalake_iceberg_transform('identity', '24:00:00', 'time');
SELECT datalake_iceberg_transform('day', 'infinity', 'timestamp');
SELECT datalake_iceberg_transform('hour', '2017-11-16', 'date');
-- Nor are the truncates of an integer that Java's Iceberg computes with a
-- wrapped int or long: a width past 2^30 for an int, and a value whose
-- truncation is less than its type's least.
SELECT datalake_iceberg_transform('truncate[2000000000]', '1000000000', 'int4');
SELECT datalake_iceberg_transform('truncate[10]', '-2147483648', 'int4');
SELECT datalake_iceberg_transform('truncate[10]', '-9223372036854775808', 'int8');

CREATE SERVER dlpart_cat FOREIGN DATA WRAPPER iceberg_catalog_fdw
  OPTIONS (type 'builtin');
CREATE SERVER dlpart_vol FOREIGN DATA WRAPPER iceberg_volume_fdw
  OPTIONS (base_path 's3://dlpart-bucket/prefix/', endpoint 'http://fake:9000');

-- A spec is checked against the table's columns when it is created.
SET client_min_messages = warning;
CREATE TABLE dlpart_t (id int, region text, ts timestamptz, n numeric(10,2))
  USING iceberg WITH (catalog = 'dlpart_cat', volume = 'dlpart_vol',
                      partition_by = 'region, day(ts), bucket(16, id), truncate(100, n)');
CREATE TABLE dlpart_quoted ("Mixed Case" int, a_bucket text)
  USING iceberg WITH (catalog = 'dlpart_cat', volume = 'dlpart_vol',
                      partition_by = ' "Mixed Case" ,TRUNCATE(4, a_bucket)');
RESET client_min_messages;
SELECT relname, reloptions FROM pg_class
WHERE relname IN ('dlpart_t', 'dlpart_quoted') ORDER BY relname;

CREATE TABLE dlpart_bad (a int)
  USING iceberg WITH (catalog = 'dlpart_cat', volume = 'dlpart_vol', partition_by = 'b');
CREATE TABLE dlpart_bad (a int)
  USING iceberg WITH (catalog = 'dlpart_cat', volume = 'dlpart_vol', partition_by = 'day(a)');
CREATE TABLE dlpart_bad (t timestamp)
  USING iceberg WITH (catalog = 'dlpart_cat', volume = 'dlpart_vol',
                      partition_by = 'day(t), hour(t)');
CREATE TABLE dlpart_bad (a int)
  USING iceberg WITH (catalog = 'dlpart_cat', volume = 'dlpart_vol', partition_by = 'a, a');
CREATE TABLE dlpart_bad (a int, a_bucket int)
  USING iceberg WITH (catalog = 'dlpart_cat', volume = 'dlpart_vol',
                      partition_by = 'bucket(2, a)');
CREATE TABLE dlpart_bad (a int)
  USING iceberg WITH (catalog = 'dlpart_cat', volume = 'dlpart_vol',
                      partition_by = 'bucket(0, a)');
CREATE TABLE dlpart_bad (a int)
  USING iceberg WITH (catalog = 'dlpart_cat', volume = 'dlpart_vol', partition_by = 'frob(a)');
CREATE TABLE dlpart_bad (a int)
  USING iceberg WITH (catalog = 'dlpart_cat', volume = 'dlpart_vol', partition_by = 'a,');
CREATE TABLE dlpart_bad (a int)
  USING iceberg WITH (catalog = 'dlpart_cat', volume = 'dlpart_vol',
                      partition_by = 'bucket(4 a)');
-- An int's truncate takes a width of up to 2^30, a bigint's any width.
CREATE TABLE dlpart_bad (a int)
  USING iceberg WITH (catalog = 'dlpart_cat', volume = 'dlpart_vol',
                      partition_by = 'truncate(2000000000, a)');
SET client_min_messages = warning;
CREATE TABLE dlpart_wide (a int, l bigint)
  USING iceberg WITH (catalog = 'dlpart_cat', volume = 'dlpart_vol',
                      partition_by = 'truncate(1073741824, a), truncate(2000000000, l)');
RESET client_min_messages;

-- The spec is the table's for good: a lake table's options cannot change.
ALTER TABLE dlpart_t SET (partition_by = 'region');
ALTER TABLE dlpart_t RESET (partition_by);

SET client_min_messages = warning;
DROP SERVER dlpart_cat CASCADE;
DROP SERVER dlpart_vol CASCADE;
RESET client_min_messages;
