-- Licensed to the Apache Software Foundation (ASF) under one or more
-- contributor license agreements.  See the NOTICE file distributed with
-- this work for additional information regarding copyright ownership.
-- The ASF licenses this file to You under the Apache License, Version 2.0
-- (the "License"); you may not use this file except in compliance with
-- the License.  You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- Privilege, TOAST ownership, metadata and name-resolution checks.
CREATE ROLE regress_catalogless_user;
-- A read-only analyst can materialize only the columns they can read.
BEGIN;
SET LOCAL catalogless.enable = on;
CREATE TABLE public.cr_input(id int, secret int) DISTRIBUTED BY (id);
INSERT INTO public.cr_input VALUES (7, 42);
GRANT SELECT (id) ON public.cr_input TO regress_catalogless_user;
REVOKE TEMP ON DATABASE :"DBNAME" FROM PUBLIC;
SET LOCAL ROLE regress_catalogless_user;
SELECT has_database_privilege(current_database(), 'TEMP') AS can_temp,
       has_schema_privilege('catalogless', 'CREATE') AS can_create,
       has_schema_privilege('catalogless', 'USAGE') AS can_use;
DO $$
BEGIN
  BEGIN
    SET LOCAL catalogless.enable = on;
    RAISE EXCEPTION 'a reader changed the creation switch';
  EXCEPTION WHEN insufficient_privilege THEN NULL;
  END;
  BEGIN
    CREATE TEMP TABLE cr_ordinary(i int) DISTRIBUTED RANDOMLY;
    RAISE EXCEPTION 'ordinary temp table created without TEMP';
  EXCEPTION WHEN insufficient_privilege THEN NULL;
  END;
  BEGIN
    CREATE TEMP TABLE catalogless.cr_denied WITH (catalogless) AS
      SELECT secret FROM public.cr_input DISTRIBUTED RANDOMLY;
    RAISE EXCEPTION 'CTAS read a column without SELECT';
  EXCEPTION WHEN insufficient_privilege THEN NULL;
  END;
END $$;
SET TRANSACTION READ ONLY;
SHOW transaction_read_only;
CREATE TEMP TABLE catalogless.cr_visible WITH (catalogless) AS
  SELECT id FROM public.cr_input DISTRIBUTED BY (id);
SELECT id FROM catalogless.cr_visible;
SELECT pg_my_temp_schema() = 0 AS no_temp_namespace;
DROP TABLE catalogless.cr_visible;
-- Even the table owner cannot use the source query to bypass READ ONLY.
RESET ROLE;
DO $$
BEGIN
  BEGIN
    CREATE TEMP TABLE catalogless.cr_bad WITH (catalogless) AS
      WITH removed AS (DELETE FROM public.cr_input RETURNING id)
      SELECT id FROM removed DISTRIBUTED BY (id);
    RAISE EXCEPTION 'read-only CTAS modified its input';
  EXCEPTION WHEN read_only_sql_transaction THEN NULL;
  END;
END $$;
ROLLBACK;

BEGIN READ ONLY;
SET LOCAL catalogless.enable = on;
SET LOCAL ROLE regress_catalogless_user;
CREATE TEMP TABLE catalogless.cr_readonly WITH (catalogless) AS
  SELECT 27 AS id DISTRIBUTED BY (id);
COMMIT;
BEGIN READ ONLY;
SET LOCAL ROLE regress_catalogless_user;
SELECT id FROM catalogless.cr_readonly;
DROP TABLE catalogless.cr_readonly;
COMMIT;

BEGIN;
SET LOCAL optimizer = off;
SET LOCAL catalogless.enable = on;

-- Force out-of-line, incompressible input. Matching distribution avoids
-- relying on Motion serialization to flatten the values for the CTAS.
CREATE TEMP TABLE cr_source(id int, payload text) DISTRIBUTED BY (id);
ALTER TABLE cr_source ALTER COLUMN payload SET STORAGE EXTERNAL;
INSERT INTO cr_source
SELECT id, (SELECT string_agg(md5(g::text), '') FROM generate_series(1,2000) g)
FROM generate_series(1,10) id;
CREATE TEMP TABLE cr_expected AS
SELECT id, md5(payload) AS digest FROM cr_source DISTRIBUTED BY (id);
CREATE TEMP TABLE cr_result WITH (catalogless) AS
SELECT * FROM cr_source DISTRIBUTED BY (id);
-- Projecting another column can leave the external payload in a virtual slot.
CREATE TEMP TABLE cr_projected WITH (catalogless) AS
SELECT id, payload, id+1 AS n FROM cr_source DISTRIBUTED BY (id);
TRUNCATE cr_source;
-- Old heap rows can have fewer physical columns than their current descriptor.
ALTER TABLE cr_expected ADD COLUMN added int DEFAULT 73;
CREATE TEMP TABLE cr_defaults WITH (catalogless) AS
SELECT * FROM cr_expected DISTRIBUTED BY (id);
DO $$
BEGIN
  IF (SELECT count(*) FROM catalogless.cr_result r JOIN cr_expected e USING (id)
      WHERE md5(r.payload) = e.digest) <> 10 THEN
    RAISE EXCEPTION 'catalogless result did not retain its TOAST values';
  END IF;
  IF (SELECT count(*) FROM catalogless.cr_projected p JOIN catalogless.cr_defaults d USING (id)
      WHERE md5(p.payload) = d.digest AND p.n = id+1 AND d.added = 73) <> 10 THEN
    RAISE EXCEPTION 'catalogless writer lost an external or missing attribute';
  END IF;
END $$;

-- Greenplum rejects FETCH BACKWARD globally. CataloglessRead must nevertheless
-- advertise its actual executor capabilities (forward-only) to the planner.

PREPARE cr_prepared AS SELECT count(*) FROM catalogless.cr_result;
EXECUTE cr_prepared;
SET LOCAL ROLE regress_catalogless_user;
DO $$
BEGIN
  BEGIN
    PERFORM count(*) FROM catalogless.cr_result;
    RAISE EXCEPTION 'reading another role''s result was allowed';
  EXCEPTION WHEN insufficient_privilege THEN NULL;
  END;
  BEGIN
    EXECUTE 'EXECUTE cr_prepared';
    RAISE EXCEPTION 'cached plan bypassed the owner check';
  EXCEPTION WHEN insufficient_privilege THEN NULL;
  END;
  BEGIN
    INSERT INTO catalogless.cr_result VALUES (11, 'not owner');
    RAISE EXCEPTION 'inserting into another role''s result was allowed';
  EXCEPTION WHEN undefined_table THEN NULL;
  END;
  BEGIN
    EXECUTE 'DROP TABLE catalogless.cr_result';
    RAISE EXCEPTION 'dropping another role''s result was allowed';
  EXCEPTION WHEN insufficient_privilege THEN NULL;
  END;
END $$;
RESET ROLE;
DEALLOCATE cr_prepared;

-- Inspecting unrelated DDL does not require marker schema access.
SAVEPOINT schema_acl;
SET LOCAL ROLE regress_catalogless_user;
CREATE TEMP TABLE catalogless.cr_private_result WITH (catalogless) AS
  SELECT 1 AS id DISTRIBUTED BY (id);
PREPARE cr_access AS SELECT * FROM catalogless.cr_private_result;
EXECUTE cr_access;
RESET ROLE;
REVOKE USAGE ON SCHEMA catalogless FROM PUBLIC;
CREATE SCHEMA cr_private;
SET LOCAL ROLE regress_catalogless_user;
CREATE TEMP VIEW cr_unrelated AS SELECT lower('ABC') AS v;
DO $$
BEGIN
  BEGIN
    CREATE TEMP TABLE catalogless.cr_denied WITH (catalogless) AS SELECT 1 AS id;
    RAISE EXCEPTION 'creation without USAGE was allowed';
  EXCEPTION WHEN insufficient_privilege THEN NULL;
  END;
  BEGIN
    EXPLAIN CREATE TEMP TABLE cr_denied WITH (catalogless) AS SELECT 1 AS id;
    RAISE EXCEPTION 'EXPLAIN without USAGE was allowed';
  EXCEPTION WHEN insufficient_privilege THEN NULL;
  END;
  BEGIN
    EXECUTE 'EXECUTE cr_access';
    RAISE EXCEPTION 'prepared statement bypassed revoked USAGE';
  EXCEPTION WHEN insufficient_privilege THEN NULL;
  END;
  BEGIN
    PERFORM * FROM catalogless.cr_private_result;
    RAISE EXCEPTION 'reading without USAGE was allowed';
  EXCEPTION WHEN insufficient_privilege THEN NULL;
  END;
  BEGIN
    DROP TABLE catalogless.cr_private_result;
    RAISE EXCEPTION 'DROP without USAGE was allowed';
  EXCEPTION WHEN insufficient_privilege THEN NULL;
  END;
  BEGIN
    PERFORM * FROM cr_private.cr_result;
    RAISE EXCEPTION 'schema access check was skipped';
  EXCEPTION WHEN insufficient_privilege THEN NULL;
  END;
  BEGIN
    PERFORM * FROM catalogless.catalogless_scan(1, 'cr_result') AS s(id int);
    RAISE EXCEPTION 'marker schema access check was skipped';
  EXCEPTION WHEN insufficient_privilege THEN NULL;
  END;
END $$;
RESET ROLE;
DEALLOCATE cr_access;
ROLLBACK TO schema_acl;
RELEASE schema_acl;
-- With USAGE restored, a role without TEMP can create a session result.
DO $$
BEGIN
  EXECUTE 'REVOKE TEMP ON DATABASE ' || quote_ident(current_database()) || ' FROM PUBLIC';
END $$;
SET LOCAL ROLE regress_catalogless_user;
CREATE TEMP TABLE cr_allowed WITH (catalogless) AS SELECT 7 AS id DISTRIBUTED RANDOMLY;
SELECT id FROM catalogless.cr_allowed;
DROP TABLE catalogless.cr_allowed;
RESET ROLE;

-- Validate column metadata before registering a result or creating files.
DO $$
BEGIN
  BEGIN
    EXECUTE 'CREATE TEMP TABLE cr_duplicate WITH (catalogless) AS SELECT 1 AS x, 2 AS x DISTRIBUTED RANDOMLY';
    RAISE EXCEPTION 'duplicate column names were allowed';
  EXCEPTION WHEN duplicate_column THEN NULL;
  END;
  BEGIN
    EXECUTE 'CREATE TEMP TABLE cr_record WITH (catalogless) AS SELECT ROW(1,2) AS x DISTRIBUTED RANDOMLY';
    RAISE EXCEPTION 'a pseudo-type column was allowed';
  EXCEPTION WHEN invalid_table_definition THEN NULL;
  END;
END $$;

CREATE FUNCTION cr_restricted() RETURNS int LANGUAGE plpgsql AS $$
BEGIN
  CREATE TEMP TABLE IF NOT EXISTS cr_source WITH (catalogless) AS SELECT 1 AS id;
  RETURN 1;
END $$;
DO $$
BEGIN
  BEGIN
    EXECUTE 'CREATE MATERIALIZED VIEW cr_mv AS SELECT cr_restricted() AS id DISTRIBUTED RANDOMLY';
    RAISE EXCEPTION 'creating inside a security-restricted operation was allowed';
  EXCEPTION WHEN insufficient_privilege THEN NULL;
  END;
END $$;
ROLLBACK;
DROP ROLE regress_catalogless_user;

BEGIN;
SET LOCAL optimizer = off;
SET LOCAL catalogless.enable = on;
SET LOCAL search_path = pg_temp, public;

CREATE TEMP TABLE scope_heap0 AS SELECT 1 AS id DISTRIBUTED RANDOMLY;
CREATE TEMP TABLE scope_heap1 AS SELECT 1 AS id DISTRIBUTED RANDOMLY;
CREATE TEMP TABLE scope_heap2 AS SELECT 1 AS id DISTRIBUTED RANDOMLY;
CREATE TEMP TABLE scope_result0 WITH (catalogless) AS SELECT 1 AS id DISTRIBUTED RANDOMLY;
CREATE TEMP TABLE scope_result1 WITH (catalogless) AS SELECT 1 AS id DISTRIBUTED RANDOMLY;
CREATE TEMP TABLE scope_result2 WITH (catalogless) AS SELECT 1 AS id DISTRIBUTED RANDOMLY;

DO $$
DECLARE
  query text;
  heap_state text;
  heap_message text;
  heap_hint text;
  result_state text;
  result_message text;
  result_hint text;
BEGIN
  FOREACH query IN ARRAY ARRAY[
    -- Forward JOIN reference, as in the SQLancer finding.
    'SELECT 1 FROM %2$s.%1$s0 FULL JOIN %2$s.%1$s1 ON %1$s2.id = %1$s1.id FULL JOIN %2$s.%1$s2 ON true',
    -- The real name is hidden by an alias.
    'SELECT %1$s0.id FROM %2$s.%1$s0 AS a',
    -- A comma-separated FROM item is outside the JOIN condition's scope.
    'SELECT 1 FROM %2$s.%1$s0, %2$s.%1$s1 JOIN %2$s.%1$s2 ON %1$s0.id = %1$s2.id',
    -- Search parent parse states when producing the alias hint.
    'SELECT (SELECT %1$s0.id) FROM %2$s.%1$s0 AS a',
    -- An unqualified name references the CTE in both cases.
    'WITH %1$s0 AS (SELECT 1 AS id) SELECT %1$s0.id FROM %1$s0 AS a',
    -- An alias hides the original relation name.
    'SELECT %2$s.%1$s0.id FROM %2$s.%1$s0 AS a'
  ] LOOP
    heap_state := NULL;
    result_state := NULL;
    BEGIN
      EXECUTE format(query, 'scope_heap', 'pg_temp');
    EXCEPTION WHEN OTHERS THEN
      GET STACKED DIAGNOSTICS heap_state = RETURNED_SQLSTATE,
        heap_message = MESSAGE_TEXT, heap_hint = PG_EXCEPTION_HINT;
    END;
    BEGIN
      EXECUTE format(query, 'scope_result', 'catalogless');
    EXCEPTION WHEN OTHERS THEN
      GET STACKED DIAGNOSTICS result_state = RETURNED_SQLSTATE,
        result_message = MESSAGE_TEXT, result_hint = PG_EXCEPTION_HINT;
    END;
    IF heap_state IS DISTINCT FROM '42P01'
       OR result_state IS DISTINCT FROM heap_state
       -- A RangeFunction has no relation OID to generate heap alias hints.
       OR NOT ((query LIKE '% AS a' AND result_message LIKE 'missing FROM-clause entry%')
         OR (replace(result_message, 'scope_result', 'scope_heap') IS NOT DISTINCT FROM heap_message
         AND replace(result_hint, 'scope_result', 'scope_heap') IS NOT DISTINCT FROM heap_hint)) THEN
      RAISE EXCEPTION 'scope diagnostic mismatch for %: heap=(%, %, %), catalogless=(%, %, %)',
        query, heap_state, heap_message, heap_hint,
        result_state, result_message, result_hint;
    END IF;
  END LOOP;
END $$;

-- The diagnostic-only lookup must not open forbidden catalog operations.
DO $$
DECLARE
  query text;
BEGIN
  FOREACH query IN ARRAY ARRAY[
    'UPDATE catalogless.scope_result0 SET id = 2',
    'TRUNCATE catalogless.scope_result0',
    'CREATE INDEX scope_result_idx ON catalogless.scope_result0(id)'
  ] LOOP
    BEGIN
      EXECUTE query;
      RAISE EXCEPTION 'catalog operation unexpectedly accepted: %', query;
    EXCEPTION
      WHEN undefined_table THEN
        IF query NOT LIKE 'UPDATE %' THEN RAISE; END IF;
      WHEN feature_not_supported THEN
        IF query LIKE 'UPDATE %' THEN RAISE; END IF;
    END;
  END LOOP;
  IF (SELECT count(*) FROM catalogless.scope_result0) <> 1 THEN
    RAISE EXCEPTION 'scope diagnostics changed the result';
  END IF;
END $$;
ROLLBACK;
