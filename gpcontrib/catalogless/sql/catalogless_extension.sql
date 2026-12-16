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

-- Extension paths: qualified names, composite values and EXPLAIN.
SET optimizer = off;
SET catalogless.enable = on;
BEGIN;
-- A missing marker must not stay cached when the function reappears.
ALTER FUNCTION catalogless.catalogless_scan(int, text) RENAME TO cl_hidden_scan;
CREATE TEMP VIEW cl_ordinary AS SELECT lower(upper('ordinary')) AS v;
DO $$
BEGIN
  BEGIN
    CREATE TEMP TABLE IF NOT EXISTS cl_ordinary WITH (catalogless) AS SELECT 1 AS id;
    RAISE EXCEPTION 'IF NOT EXISTS bypassed the missing marker check';
  EXCEPTION WHEN object_not_in_prerequisite_state THEN
    IF SQLERRM NOT LIKE '%extension is not installed%' THEN RAISE; END IF;
  END;
  BEGIN
    CREATE TEMP TABLE cl_missing WITH (catalogless) AS SELECT 1 AS id DISTRIBUTED BY (id);
    RAISE EXCEPTION 'missing marker was accepted';
  EXCEPTION WHEN object_not_in_prerequisite_state THEN
    IF SQLERRM NOT LIKE '%extension is not installed%' THEN RAISE; END IF;
  END;
END $$;
ALTER FUNCTION catalogless.cl_hidden_scan(int, text) RENAME TO catalogless_scan;
-- Stored definitions must reject marker calls even before the first CTAS.
CREATE TABLE public.cl_empty_guard(id int) DISTRIBUTED BY (id);
SAVEPOINT empty_guard;
CREATE POLICY cl_empty_policy ON public.cl_empty_guard USING
  (EXISTS (SELECT 1 FROM catalogless.catalogless_scan(0 + 1, 'cl') AS s(id int)));
ROLLBACK TO empty_guard;
CREATE RULE cl_empty_rule AS ON INSERT TO public.cl_empty_guard DO ALSO
  SELECT * FROM catalogless.catalogless_scan(1, 'c' || 'l') AS s(id int);
ROLLBACK TO empty_guard;
RELEASE empty_guard;
DROP TABLE public.cl_empty_guard;
CREATE TEMP TABLE ce WITH (catalogless) AS
SELECT g AS id, 'v' || g AS payload FROM generate_series(1,3) g DISTRIBUTED BY (id);
CREATE TEMP TABLE ce_heap AS SELECT * FROM catalogless.ce DISTRIBUTED BY (id);
SELECT sum(ce.id) = 6 AS qualified_column_ok FROM catalogless.ce;
DO $$
DECLARE
  virtual_rows text[];
  heap_rows text[];
BEGIN
  SELECT array_agg(row_to_json(c)::text ORDER BY c.a) INTO virtual_rows FROM catalogless.ce c(a,b);
  SELECT array_agg(row_to_json(c)::text ORDER BY c.a) INTO heap_rows FROM ce_heap c(a,b);
  IF virtual_rows IS DISTINCT FROM heap_rows THEN
    RAISE EXCEPTION 'whole-row aliases differ: % / %', virtual_rows, heap_rows;
  END IF;
  SELECT array_agg(row_to_json(c)::text ORDER BY g) INTO virtual_rows
  FROM generate_series(1,4) g LEFT JOIN catalogless.ce c ON c.id=g;
  SELECT array_agg(row_to_json(c)::text ORDER BY g) INTO heap_rows
  FROM generate_series(1,4) g LEFT JOIN ce_heap c ON c.id=g;
  IF virtual_rows IS DISTINCT FROM heap_rows THEN
    RAISE EXCEPTION 'whole-row outer join differs: % / %', virtual_rows, heap_rows;
  END IF;
END $$;
-- Exercise borrowed slots with NULLs, odd lengths and a row larger than 1 MiB.
CREATE TEMP TABLE ce_sizes WITH (catalogless) AS
SELECT i, CASE WHEN i = 2 THEN NULL
               WHEN i = 3 THEN repeat('x', 1048581)
               ELSE repeat('y', i) END AS v, i::bigint AS n
FROM generate_series(1, 5) i DISTRIBUTED REPLICATED;
DO $$
DECLARE
  seen int := 0;
  rec record;
  expected text;
BEGIN
  FOR rec IN SELECT s.i, s.v, s.n, row_to_json(s) AS obj FROM catalogless.ce_sizes s LOOP
    expected := CASE WHEN rec.i = 2 THEN NULL
                     WHEN rec.i = 3 THEN repeat('x', 1048581)
                     ELSE repeat('y', rec.i) END;
    IF rec.v IS DISTINCT FROM expected OR rec.n IS DISTINCT FROM rec.i
       OR rec.obj->>'v' IS DISTINCT FROM expected THEN
      RAISE EXCEPTION 'corrupt catalogless row %', rec.i;
    END IF;
    seen := seen + 1;
  END LOOP;
  IF seen <> 5 THEN RAISE EXCEPTION 'wrong row count %', seen; END IF;
END $$;
DROP TABLE catalogless.ce_sizes;
DO $$
BEGIN
  BEGIN
    EXPLAIN ANALYZE CREATE TEMP TABLE ce_explain WITH (catalogless)
      AS SELECT 1 AS id DISTRIBUTED RANDOMLY;
    RAISE EXCEPTION 'EXPLAIN ANALYZE unexpectedly accepted';
  EXCEPTION WHEN feature_not_supported THEN NULL;
  END;
END $$;
DO $$
BEGIN
  BEGIN
    PERFORM * FROM catalogless.catalogless_scan(0, 'missing') AS t(id int);
    RAISE EXCEPTION 'invalid marker identity was accepted';
  EXCEPTION WHEN undefined_table THEN NULL;
  END;
  BEGIN
    PERFORM catalogless.catalogless_drop_internal('ce', 1);
    RAISE EXCEPTION 'internal drop was accepted on the coordinator';
  EXCEPTION WHEN feature_not_supported THEN NULL;
  END;
END $$;
-- Disabled catalogless options must not reach the ordinary CTAS receiver.
DO $$
DECLARE line text;
BEGIN
  EXECUTE 'EXPLAIN ANALYZE CREATE TEMP TABLE ce_plain WITH (catalogless=false, fillfactor=80) AS SELECT 7 AS id DISTRIBUTED BY (id)';
  IF (SELECT id FROM ce_plain) <> 7 OR NOT EXISTS
      (SELECT FROM pg_class WHERE oid = 'ce_plain'::regclass AND 'fillfactor=80' = ANY(reloptions)) THEN
    RAISE EXCEPTION 'ordinary EXPLAIN ANALYZE CTAS lost data or an option';
  END IF;
  FOR line IN EXECUTE 'EXPLAIN (COSTS OFF) SELECT * FROM catalogless.ce WHERE false' LOOP
    IF line LIKE '%CataloglessRead%' THEN
      RAISE EXCEPTION 'custom path replaced a proven empty relation';
    END IF;
  END LOOP;
  BEGIN
    PERFORM * FROM catalogless.catalogless_scan(0, 'missing') AS t(id int) WHERE false;
    RAISE EXCEPTION 'dummy relation skipped marker validation';
  EXCEPTION WHEN undefined_table THEN NULL;
  END;
END $$;
-- Persisted expressions must never retain session-local identities.
CREATE TABLE public.cl_guard(id int) DISTRIBUTED BY (id);
INSERT INTO public.cl_guard VALUES (91);
-- Check the destination namespace even when public wins in FROM.
CREATE TEMP TABLE cl_guard WITH (catalogless) AS SELECT 7 AS id DISTRIBUTED BY (id);
CREATE TEMP TABLE cl_other(id int) DISTRIBUTED BY (id);
CREATE TABLE catalogless.cl_other(id int) DISTRIBUTED BY (id);
SET LOCAL search_path = public, pg_temp;
DO $$
DECLARE cmd text;
BEGIN
  FOREACH cmd IN ARRAY ARRAY[
    'CREATE TEMP TABLE IF NOT EXISTS fresh WITH (catalogless) AS SELECT 1/0 AS id',
    'EXPLAIN (FORMAT JSON) CREATE TEMP TABLE IF NOT EXISTS ce_heap WITH (catalogless) AS SELECT 1/0 AS id'
  ] LOOP
    BEGIN
      EXECUTE cmd;
      RAISE EXCEPTION 'accepted %', cmd;
    EXCEPTION WHEN feature_not_supported THEN
      IF SQLERRM NOT LIKE '%IF NOT EXISTS%' THEN RAISE; END IF;
    END;
  END LOOP;
  FOREACH cmd IN ARRAY ARRAY[
    'EXPLAIN ANALYZE CREATE TABLE IF NOT EXISTS catalogless.cl_guard USING heap AS SELECT 1/0 AS id',
    'CREATE SEQUENCE IF NOT EXISTS catalogless.cl_guard',
    'CREATE INDEX IF NOT EXISTS cl_guard ON catalogless.cl_other(id)'
  ] LOOP
    BEGIN
      EXECUTE cmd;
      RAISE EXCEPTION 'accepted %', cmd;
    EXCEPTION WHEN duplicate_table THEN NULL;
    END;
  END LOOP;
  IF (SELECT id FROM cl_guard) IS DISTINCT FROM 91
     OR (SELECT id FROM catalogless.cl_guard) IS DISTINCT FROM 7 THEN
    RAISE EXCEPTION 'creation attempt changed an existing relation';
  END IF;
END $$;
RESET search_path;
COPY cl_guard TO STDOUT;
SAVEPOINT forbidden_copy;
COPY catalogless.cl_guard TO STDOUT;
ROLLBACK TO forbidden_copy;
RELEASE forbidden_copy;
COPY (SELECT id FROM catalogless.cl_guard) TO STDOUT;
-- Check only the sources actually targeted by the row lock.
DO $$
BEGIN
  PERFORM h.id FROM public.cl_guard h, catalogless.cl_guard c WHERE h.id > c.id FOR UPDATE OF h;
  IF NOT FOUND THEN RAISE EXCEPTION 'ordinary row lock lost the row'; END IF;
END $$;
DO $test$
DECLARE cmd text;
BEGIN
  FOREACH cmd IN ARRAY ARRAY[
    'CREATE FUNCTION cl_bad() RETURNS bigint LANGUAGE SQL BEGIN ATOMIC SELECT count(*) FROM catalogless.cl_guard; END',
    'CREATE FUNCTION cl_bad() RETURNS void LANGUAGE SQL BEGIN ATOMIC INSERT INTO catalogless.cl_guard VALUES (5); END',
    'CREATE POLICY cl_policy ON public.cl_guard USING (EXISTS (SELECT 1 FROM catalogless.cl_guard))',
    'CREATE POLICY cl_marker_policy ON public.cl_guard USING (EXISTS (SELECT 1 FROM catalogless.catalogless_scan(1, ''cl_guard'') AS s(id int)))',
    'CREATE RULE cl_marker_rule AS ON INSERT TO public.cl_guard DO ALSO SELECT * FROM catalogless.catalogless_scan(1, ''cl_guard'') AS s(id int)',
    'SELECT * FROM (SELECT * FROM (SELECT * FROM catalogless.cl_guard) s) sub FOR SHARE OF sub',
    'SELECT * FROM (SELECT * FROM catalogless.cl_guard) sub FOR UPDATE',
    'PREPARE cl_lock(int) AS SELECT * FROM (SELECT * FROM catalogless.cl_guard WHERE id = $1) sub FOR SHARE OF sub',
    'CREATE RULE cl_also AS ON INSERT TO public.cl_guard DO ALSO INSERT INTO catalogless.cl_guard VALUES (9)',
    'CREATE RULE cl_instead AS ON INSERT TO public.cl_guard DO INSTEAD INSERT INTO catalogless.cl_guard VALUES (9)',
    'TRUNCATE catalogless.cl_guard', 'ALTER TABLE catalogless.cl_guard ADD COLUMN wrong int',
    'COMMENT ON TABLE catalogless.cl_guard IS ''wrong''', 'COMMENT ON COLUMN catalogless.cl_guard.id IS ''wrong''',
    'CREATE TEMP TABLE cl_like (LIKE catalogless.cl_guard) DISTRIBUTED RANDOMLY',
    'LOCK TABLE catalogless.cl_guard', 'GRANT SELECT ON catalogless.cl_guard TO PUBLIC',
    'UPDATE catalogless.cl_guard SET id = 0', 'DELETE FROM catalogless.cl_guard',
    'CREATE VIEW cl_bad_view AS SELECT * FROM catalogless.cl_guard',
    'CREATE MATERIALIZED VIEW cl_bad_mv AS SELECT * FROM catalogless.cl_guard DISTRIBUTED RANDOMLY'
  ] LOOP
    BEGIN
      EXECUTE cmd;
      RAISE EXCEPTION 'accepted %', cmd;
    EXCEPTION
      WHEN undefined_table THEN
        IF cmd NOT LIKE 'UPDATE %' AND cmd NOT LIKE 'DELETE %'
           AND cmd NOT LIKE '%INSERT INTO catalogless.cl_guard %' THEN RAISE; END IF;
      WHEN feature_not_supported THEN
        IF SQLERRM NOT LIKE '%catalogless%' THEN RAISE; END IF;
    END;
  END LOOP;
  FOREACH cmd IN ARRAY ARRAY[
    'CREATE TEMP TABLE catalogless.cl_other WITH (catalogless) AS SELECT 1 AS id DISTRIBUTED RANDOMLY',
    'CREATE TABLE catalogless.cl_guard(id int) DISTRIBUTED BY (id)',
    'CREATE TABLE catalogless.cl_guard AS SELECT 1 AS id DISTRIBUTED RANDOMLY',
    'CREATE INDEX cl_guard ON catalogless.cl_other(id)',
    'ALTER TABLE catalogless.cl_other RENAME TO cl_guard',
    'ALTER TABLE public.cl_guard SET SCHEMA catalogless'
  ] LOOP
    BEGIN
      EXECUTE cmd;
      RAISE EXCEPTION 'accepted %', cmd;
    EXCEPTION WHEN duplicate_table THEN NULL;
    END;
  END LOOP;
  BEGIN
    PERFORM catalogless.cl_guard.id FROM catalogless.cl_guard;
    RAISE EXCEPTION 'unexpected three-part column reference';
  EXCEPTION WHEN undefined_table THEN NULL;
  END;
  BEGIN
    PERFORM 1 FROM catalogless.cl_guard, public.cl_guard;
    RAISE EXCEPTION 'expected a name conflict without aliases';
  EXCEPTION WHEN duplicate_alias THEN NULL;
  END;
  IF (SELECT c.id + p.id FROM catalogless.cl_guard c, public.cl_guard p) <> 98 THEN
    RAISE EXCEPTION 'aliased sources resolved incorrectly';
  END IF;
  IF (SELECT id FROM catalogless.cl_guard) <> 7 OR (SELECT id FROM cl_guard) <> 91 OR (SELECT id FROM public.cl_guard) <> 91
     OR 'cl_guard'::regclass <> 'public.cl_guard'::regclass
     OR to_regclass('cl_guard') IS DISTINCT FROM 'public.cl_guard'::regclass
     OR to_regclass('ce') IS NOT NULL
     OR to_regclass('catalogless.cl_guard') IS NOT NULL THEN
    RAISE EXCEPTION 'incorrect shadowing or regclass lookup';
  END IF;
  BEGIN
    PERFORM 'catalogless.cl_guard'::regclass;
    RAISE EXCEPTION 'regclass found a virtual table';
  EXCEPTION WHEN undefined_table THEN NULL;
  END;
  IF (WITH cl_guard AS (SELECT 99 AS id) SELECT id FROM cl_guard) <> 99
     OR (WITH cl_guard AS (SELECT 88 AS id) SELECT (SELECT id FROM cl_guard)) <> 88 THEN
    RAISE EXCEPTION 'CTE did not shadow the ordinary table';
  END IF;
END $test$;
-- A real temporary table can use the same name, in either creation order.
SET LOCAL search_path = pg_temp, catalogless, public;
CREATE TEMP TABLE cl_guard AS SELECT 12 AS id DISTRIBUTED BY (id);
SELECT g.id, c.id, p.id FROM cl_guard g, catalogless.cl_guard c, public.cl_guard p;
DROP TABLE pg_temp.cl_guard;
CREATE TEMP TABLE ce_heap WITH (catalogless) AS SELECT 13 AS id DISTRIBUTED BY (id);
SELECT id FROM catalogless.ce_heap;
SELECT count(*) FROM pg_temp.ce_heap;
DROP TABLE catalogless.ce_heap;
RESET search_path;
-- DROP follows the same catalog-first rule as SELECT and TRUNCATE.
SAVEPOINT catalog_ddl;
TRUNCATE cl_guard;
SELECT count(*) FROM public.cl_guard;
SELECT id FROM catalogless.cl_guard;
ROLLBACK TO catalog_ddl;
DROP TABLE cl_guard;
SELECT to_regclass('public.cl_guard') IS NULL AS catalog_dropped;
SELECT id FROM catalogless.cl_guard;
INSERT INTO cl_other SELECT id FROM catalogless.cl_guard;
UPDATE cl_other SET id = c.id + 1 FROM catalogless.cl_guard c WHERE cl_other.id = c.id;
DELETE FROM cl_other USING catalogless.cl_guard c WHERE cl_other.id = c.id + 1;
DO $$ BEGIN
  IF EXISTS (SELECT FROM cl_other) THEN RAISE EXCEPTION 'wrong DML source'; END IF;
END $$;
PREPARE cl_again AS SELECT id FROM catalogless.cl_guard;
EXECUTE cl_again;
-- A namesake in public cannot redirect an explicitly qualified plan.
CREATE TABLE public.cl_guard(id int) DISTRIBUTED BY (id);
INSERT INTO public.cl_guard VALUES (101);
EXECUTE cl_again;
DROP TABLE public.cl_guard;
EXECUTE cl_again;
DROP TABLE catalogless.cl_guard;
CREATE TEMP TABLE cl_guard WITH (catalogless) AS SELECT 22 AS id DISTRIBUTED BY (id);
EXECUTE cl_again;
DEALLOCATE cl_again;
ROLLBACK;
RESET optimizer;
RESET catalogless.enable;
