-- UPDATE and DELETE of Builtin tables, against the real agent and an S3
-- service.
--
-- A changed row's position goes in a position delete file, and an UPDATE
-- writes the new row like an INSERT; everything a transaction writes to a
-- table is one new version of it.  What is checked is what a user sees: the rows
-- after each change, the transaction rules around them, and what is refused.
-- That other engines read the deletes the same way is checked by hand (see
-- the commit that added this).
--
-- Runs where DATALAKE_TEST_AGENT_ENDPOINT and DATALAKE_TEST_S3_* are set, like
-- builtin_agent_rw, under a prefix of its own.
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS datalake_fdw;
CREATE EXTENSION IF NOT EXISTS datalake_fdw_test;
DROP TABLE IF EXISTS dldml_t, dldml_s, dldml_h, dldml_big, dldml_e CASCADE;
DROP SERVER IF EXISTS dldml_cat CASCADE;
DROP SERVER IF EXISTS dldml_vol CASCADE;
DROP ROLE IF EXISTS dldml_role;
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
SELECT format('s3://%s/datalake_builtin_agent_dml/%s', :'bucket',
			  to_char(clock_timestamp(), 'YYYYMMDDHH24MISSUS')) AS base \gset
SELECT coalesce(nullif(:'region', ''), 'us-east-1') AS region,
	   coalesce(nullif(:'path_style', ''), 'true') AS path_style \gset
CREATE SERVER dldml_vol FOREIGN DATA WRAPPER iceberg_volume_fdw
  OPTIONS (base_path :'base', endpoint :'s3_endpoint', region :'region',
		   path_style_access :'path_style');
CREATE USER MAPPING FOR CURRENT_USER SERVER dldml_vol
  OPTIONS (access_key_id :'access_key', secret_access_key :'secret_key');
\set ECHO all

CREATE SERVER dldml_cat FOREIGN DATA WRAPPER iceberg_catalog_fdw
  OPTIONS (type 'builtin');
-- The version a table is at: the number its metadata file starts with.
CREATE FUNCTION pg_temp.version(rel regclass) RETURNS int
  LANGUAGE sql AS $$
	SELECT substring(metadata_location from '/metadata/(\d+)-')::int
	FROM iceberg_builtin_heads() h WHERE h.relid = rel
  $$;

CREATE TABLE dldml_t (id int, v text, n numeric(10,2))
  USING iceberg WITH (catalog = 'dldml_cat', volume = 'dldml_vol', purge_on_drop = true);
CREATE TABLE dldml_s (id int, w text)
  USING iceberg WITH (catalog = 'dldml_cat', volume = 'dldml_vol', purge_on_drop = true);
CREATE TABLE dldml_h (id int, w text) DISTRIBUTED BY (id);
INSERT INTO dldml_t SELECT i, 'v' || i, i * 1.5 FROM generate_series(1, 20) i;
INSERT INTO dldml_s VALUES (1, 'a'), (2, 'b'), (2, 'b'), (3, 'c');
INSERT INTO dldml_h VALUES (4, 'h4'), (5, 'h5'), (5, 'h5');

-- The scan under the change is the lake table's own.
EXPLAIN (COSTS OFF) DELETE FROM dldml_t WHERE id % 2 = 0;
EXPLAIN (COSTS OFF) UPDATE dldml_t SET v = 'x' WHERE id < 6;

-- A statement on its own is one new version; later ones read what earlier ones did.
DELETE FROM dldml_t WHERE id % 2 = 0;
SELECT pg_temp.version('dldml_t');
SELECT count(*), sum(id) FROM dldml_t;
UPDATE dldml_t SET v = 'u' || id WHERE id < 6;
UPDATE dldml_t SET n = n + 100 WHERE id = 7;
SELECT * FROM dldml_t ORDER BY id;

-- RETURNING after an UPDATE is the new row.
UPDATE dldml_t SET v = 'r' WHERE id = 9 RETURNING id, v, n;

-- From another lake table, and from a heap table.  A row the join matches
-- twice is changed once, as in a heap table.
UPDATE dldml_t SET v = dldml_s.w FROM dldml_s WHERE dldml_t.id = dldml_s.id;
UPDATE dldml_t SET v = dldml_h.w FROM dldml_h WHERE dldml_t.id = dldml_h.id;
DELETE FROM dldml_t USING dldml_h WHERE dldml_t.id = dldml_h.id AND dldml_h.w = 'h4';
DELETE FROM dldml_t WHERE id IN (SELECT id FROM dldml_s WHERE w = 'c');
SELECT * FROM dldml_t ORDER BY id;

-- A change that matches nothing leaves the version alone.
UPDATE dldml_t SET v = 'none' WHERE false;
DELETE FROM dldml_t WHERE id > 1000;
SELECT pg_temp.version('dldml_t');

-- Transactions: a rollback takes the changes back, a savepoint its own.
BEGIN;
UPDATE dldml_t SET v = 'tx' WHERE id = 1;
DELETE FROM dldml_t WHERE id = 11;
UPDATE dldml_t SET v = v || '2' WHERE id = 1;
SELECT * FROM dldml_t WHERE id IN (1, 11) ORDER BY id;
ROLLBACK;
SELECT * FROM dldml_t WHERE id IN (1, 11) ORDER BY id;
BEGIN;
UPDATE dldml_t SET v = 'kept' WHERE id = 1;
SAVEPOINT s;
DELETE FROM dldml_t;
SELECT count(*) AS inside_savepoint FROM dldml_t;
ROLLBACK TO SAVEPOINT s;
UPDATE dldml_t SET v = 'kept too' WHERE id = 13;
COMMIT;
SELECT * FROM dldml_t ORDER BY id;

-- A transaction is one new version, whatever its statements did, and each
-- statement reads what the ones before it did: a row it inserted can be
-- changed and deleted again before it commits.
SELECT pg_temp.version('dldml_t') AS before \gset
BEGIN;
INSERT INTO dldml_t VALUES (200, 'ins', 2), (201, 'ins', 2);
UPDATE dldml_t SET v = 'upd' WHERE id = 200;
UPDATE dldml_t SET v = v || '2' WHERE id = 200;
DELETE FROM dldml_t WHERE id = 201;
UPDATE dldml_t SET v = v || '3' WHERE id = 1;
SELECT * FROM dldml_t WHERE id IN (1, 200, 201) ORDER BY id;
COMMIT;
SELECT pg_temp.version('dldml_t') - :before AS new_versions;
SELECT * FROM dldml_t WHERE id IN (1, 200, 201) ORDER BY id;
DELETE FROM dldml_t WHERE id = 200;

-- A table with no rows yet: the deletes of a transaction that inserted the
-- rows it deletes are made against a version with no snapshot.  A savepoint
-- rolled back takes its change with it, and the version the change read.
CREATE TABLE dldml_e (id int)
  USING iceberg WITH (catalog = 'dldml_cat', volume = 'dldml_vol', purge_on_drop = true);
BEGIN;
INSERT INTO dldml_e SELECT generate_series(1, 10);
DELETE FROM dldml_e WHERE id > 5;
UPDATE dldml_e SET id = id * 10 WHERE id = 1;
COMMIT;
SELECT pg_temp.version('dldml_e'), count(*), sum(id) FROM dldml_e;
BEGIN;
INSERT INTO dldml_e VALUES (7);
SAVEPOINT s;
UPDATE dldml_e SET id = 70 WHERE id = 7;
ROLLBACK TO SAVEPOINT s;
DELETE FROM dldml_e WHERE id = 2;
COMMIT;
SELECT pg_temp.version('dldml_e'), array_agg(id ORDER BY id) FROM dldml_e;

-- A plan that is kept reads the version current at each execution.
PREPARE dldml_upd(int) AS UPDATE dldml_t SET v = v || '!' WHERE id = $1;
EXECUTE dldml_upd(15);
EXECUTE dldml_upd(15);
DEALLOCATE dldml_upd;
SELECT * FROM dldml_t WHERE id = 15;

-- EXPLAIN ANALYZE runs the change; how many rows each segment filtered out
-- depends on where the rows went, so that line is left out.
CREATE FUNCTION pg_temp.analyzed(query text) RETURNS SETOF text
  LANGUAGE plpgsql AS $$
DECLARE
  line text;
BEGIN
  FOR line IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) ' || query
  LOOP
    IF line NOT LIKE '%Rows Removed%' THEN
      RETURN NEXT line;
    END IF;
  END LOOP;
END
$$;
SELECT pg_temp.analyzed('DELETE FROM dldml_t WHERE id = 17');
SELECT count(*) FROM dldml_t WHERE id = 17;

-- The privilege asked is the one for the columns named, though the plan
-- assigns every column.
SET client_min_messages = warning;
CREATE ROLE dldml_role;
RESET client_min_messages;
GRANT SELECT, UPDATE (v) ON dldml_t TO dldml_role;
SET ROLE dldml_role;
UPDATE dldml_t SET v = 'by role' WHERE id = 19;
UPDATE dldml_t SET id = 99 WHERE id = 19;
DELETE FROM dldml_t WHERE id = 19;
RESET ROLE;
SELECT * FROM dldml_t WHERE id = 19;

-- What is refused, before anything is written.  DELETE ... RETURNING would
-- return the deleted row, which is never read; a row trigger would be handed
-- it too.
DELETE FROM dldml_t WHERE id = 1 RETURNING *;
MERGE INTO dldml_t USING dldml_s ON dldml_t.id = dldml_s.id
  WHEN MATCHED THEN UPDATE SET v = dldml_s.w;
SELECT * FROM dldml_t WHERE id = 1 FOR UPDATE;
CREATE FUNCTION pg_temp.dldml_trigger() RETURNS trigger LANGUAGE plpgsql
  AS $$ BEGIN RETURN NEW; END $$;
CREATE TRIGGER dldml_trigger BEFORE UPDATE ON dldml_s
  FOR EACH ROW EXECUTE FUNCTION pg_temp.dldml_trigger();
UPDATE dldml_s SET w = 'z';
DROP TRIGGER dldml_trigger ON dldml_s;
SELECT * FROM dldml_t ORDER BY id;

-- Many files on every segment: each segment's deletes are one file, and every
-- scan after them skips exactly the rows they name, on every round.
CREATE TABLE dldml_big (id int, payload text)
  USING iceberg WITH (catalog = 'dldml_cat', volume = 'dldml_vol', purge_on_drop = true);
SET iceberg.target_file_size = 1;
SET iceberg.batch_rows = 2000;
INSERT INTO dldml_big
  SELECT i, md5(i::text) || md5((i + 1)::text) || md5((i + 2)::text)
  FROM generate_series(1, 100000) i;
RESET iceberg.target_file_size;
RESET iceberg.batch_rows;
DELETE FROM dldml_big WHERE id % 3 = 0;
UPDATE dldml_big SET payload = 'u' WHERE id % 5 = 0;
DELETE FROM dldml_big WHERE id % 7 = 0;
UPDATE dldml_big SET payload = 'w' WHERE id % 11 = 0;
SELECT count(*), sum(id), count(*) FILTER (WHERE payload = 'u') AS u,
       count(*) FILTER (WHERE payload = 'w') AS w
FROM dldml_big;
SELECT count(*), sum(i), count(*) FILTER (WHERE i % 5 = 0 AND i % 11 <> 0) AS u,
       count(*) FILTER (WHERE i % 11 = 0) AS w
FROM generate_series(1, 100000) i WHERE i % 3 <> 0 AND i % 7 <> 0;

-- A row a join matches twice is changed once and counted once, by an
-- UPDATE and by a DELETE alike: the second match finds it already changed by
-- the statement.
SELECT id, n FROM dldml_t WHERE id = 5;
UPDATE dldml_t SET n = n + 1 FROM dldml_h
  WHERE dldml_t.id = dldml_h.id AND dldml_h.id = 5;
\echo :ROW_COUNT
SELECT id, n FROM dldml_t WHERE id = 5;
DELETE FROM dldml_t USING dldml_h
  WHERE dldml_t.id = dldml_h.id AND dldml_h.id = 5;
\echo :ROW_COUNT
SELECT count(*) FROM dldml_t WHERE id = 5;

-- Everything, then something new.
DELETE FROM dldml_t;
SELECT count(*) FROM dldml_t;
INSERT INTO dldml_t VALUES (100, 'new', 1);
SELECT * FROM dldml_t;

SET client_min_messages = warning;
DROP TABLE dldml_t, dldml_s, dldml_h, dldml_big, dldml_e;
DROP OWNED BY dldml_role;
DROP ROLE dldml_role;
DROP SERVER dldml_cat CASCADE;
DROP SERVER dldml_vol CASCADE;
RESET client_min_messages;
