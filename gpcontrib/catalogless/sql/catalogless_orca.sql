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

-- Verify fallback from GPORCA to the PostgreSQL planner for catalogless queries.
\pset format unaligned
\pset tuples_only on
BEGIN;
SET LOCAL catalogless.enable = on;
SET LOCAL gp_enable_direct_dispatch = on;
SET LOCAL plan_cache_mode = force_generic_plan;
DO $$
BEGIN
  IF gp_opt_version() NOT LIKE '%without ORCA%' THEN
    SET LOCAL optimizer = on;
    SET LOCAL optimizer_enable_direct_dispatch = on;
  END IF;
END $$;

CREATE TEMP TABLE co_src AS
  SELECT i, i + 10 AS k FROM generate_series(1, 120) i DISTRIBUTED BY (i);
CREATE TEMP TABLE co_stage WITH (catalogless) AS
  SELECT * FROM co_src DISTRIBUTED BY (i);
CREATE TEMP TABLE co_copy WITH (catalogless) AS
  SELECT * FROM catalogless.co_stage DISTRIBUTED RANDOMLY;

-- The marker is a placeholder. Only a CustomScan may execute it.
SELECT proexeclocation = 'a' FROM pg_proc
WHERE oid = 'catalogless.catalogless_scan(int,text)'::regprocedure;
DO $$
DECLARE
  q text;
  line text;
  plan text;
BEGIN
  FOREACH q IN ARRAY ARRAY[
    'SELECT * FROM catalogless.co_stage',
    'SELECT sum(k) FROM catalogless.co_copy',
    'SELECT a.k FROM catalogless.co_copy a JOIN co_src b USING (i) WHERE b.i = 17',
    'CREATE TEMP TABLE co_more WITH (catalogless) AS SELECT * FROM catalogless.co_stage DISTRIBUTED BY (i)'
  ] LOOP
    plan := '';
    FOR line IN EXECUTE 'EXPLAIN (COSTS OFF) ' || q LOOP
      plan := plan || line || E'\n';
    END LOOP;
    IF plan NOT LIKE '%Optimizer: Postgres query optimizer%' OR
       plan NOT LIKE '%Custom Scan (CataloglessRead)%' OR plan LIKE '%Function Scan%' THEN
      RAISE EXCEPTION 'expected PostgreSQL planner with a catalogless scan for %, got %', q, plan;
    END IF;
  END LOOP;

  -- The target alone forces the PostgreSQL planner, even for an ordinary source.
  plan := '';
  FOR line IN EXECUTE 'EXPLAIN (COSTS OFF) CREATE TEMP TABLE co_more WITH (catalogless) AS SELECT * FROM co_src DISTRIBUTED BY (i)' LOOP
    plan := plan || line || E'\n';
  END LOOP;
  IF plan NOT LIKE '%Optimizer: Postgres query optimizer%' THEN
    RAISE EXCEPTION 'expected PostgreSQL planner for catalogless CTAS, got %', plan;
  END IF;

  -- A planning error must also restore both session settings.
  BEGIN
    EXECUTE 'EXPLAIN SELECT 1 / 0 FROM catalogless.co_stage';
    RAISE EXCEPTION 'expected division by zero';
  EXCEPTION WHEN division_by_zero THEN NULL;
  END;
  IF gp_opt_version() NOT LIKE '%without ORCA%' THEN
    plan := '';
    FOR line IN EXECUTE 'EXPLAIN (COSTS OFF) SELECT * FROM co_src' LOOP
      plan := plan || line || E'\n';
    END LOOP;
    IF plan NOT LIKE '%Optimizer: GPORCA%' OR plan LIKE '%CataloglessRead%' THEN
      RAISE EXCEPTION 'ordinary query did not return to ORCA: %', plan;
    END IF;
  END IF;
END $$;

-- The custom path provides a composite slot for whole-row Vars.
SELECT s FROM catalogless.co_stage s WHERE i = 17;
SELECT row_to_json(s) FROM catalogless.co_stage s WHERE i = 17;
-- The scan must read all files even with a constant on a heap hash key.
SELECT count(*), sum(a.k) FROM catalogless.co_copy a JOIN co_src b USING (i) WHERE b.i = 17;
SELECT count(*), sum(a.k) FROM catalogless.co_copy a JOIN catalogless.co_stage b USING (i);
PREPARE co_read AS SELECT count(*), sum(i), sum(k) FROM catalogless.co_stage;
EXECUTE co_read;
SAVEPOINT before_change;
DROP TABLE catalogless.co_stage;
CREATE TEMP TABLE co_stage WITH (catalogless) AS
  SELECT i + 120 AS i, k FROM catalogless.co_copy DISTRIBUTED BY (i);
EXECUTE co_read;
ROLLBACK TO before_change;
EXECUTE co_read;
DEALLOCATE co_read;
SELECT count(*), (SELECT max(i) FROM catalogless.co_copy) FROM catalogless.co_stage;
SELECT count(*) FROM (SELECT i FROM catalogless.co_stage UNION ALL SELECT i FROM catalogless.co_copy) u;
-- Replicated input rows must be counted only once.
CREATE TEMP TABLE co_repl WITH (catalogless) AS
  SELECT i FROM co_src DISTRIBUTED REPLICATED;
SELECT count(*) FROM catalogless.co_repl JOIN catalogless.co_stage USING (i);
SELECT current_setting('gp_enable_direct_dispatch') = 'on' AND
  (gp_opt_version() LIKE '%without ORCA%' OR
   (current_setting('optimizer') = 'on' AND
    current_setting('optimizer_enable_direct_dispatch') = 'on'));
SET LOCAL optimizer = off;
SELECT count(*), sum(k) FROM catalogless.co_copy;
ROLLBACK;
