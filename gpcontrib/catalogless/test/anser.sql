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

-- Run with psql on three segments with Anser enabled and preloaded before
-- catalogless. Require real runtime filters, even when comparing row counts.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL optimizer = off;
SET LOCAL catalogless.enable = on;
SET LOCAL gp_enable_direct_dispatch = on;
SET LOCAL anser.runtime_filter = on;
SET LOCAL anser.runtime_filter_inplace = off;
SET LOCAL anser.timeout_ms = 2500;
SET LOCAL enable_nestloop = off;
SET LOCAL enable_mergejoin = off;
SET LOCAL join_collapse_limit = 1;
SET LOCAL from_collapse_limit = 1;

CREATE TEMP TABLE cl_build AS
SELECT i AS id, 1 AS dist FROM generate_series(1,16000) i DISTRIBUTED BY (dist);
CREATE TEMP TABLE cl_probe AS
SELECT i AS id, i % 27 AS pad FROM generate_series(1,18000) i DISTRIBUTED BY (pad);
ANALYZE cl_build;
ANALYZE cl_probe;
CREATE TEMP TABLE cl_small WITH (catalogless) AS
SELECT i AS id FROM generate_series(1,120) i DISTRIBUTED BY (id);

-- An ordinary query can dispatch the build to two segments. Only one has
-- rows. Delay it so an unexpected third producer could complete the filter
-- with two empty parts before any real keys arrive.
DO $$
DECLARE
  predicate text := ' WHERE b.dist IN (1, 2) AND
                      CASE WHEN b.id = 1 THEN pg_sleep(0.25)::text IS NOT NULL
                           ELSE true END';
  source text := 'SELECT b.id, p.id AS matched
                  FROM cl_build b LEFT JOIN cl_probe p ON b.id = p.id' || predicate;
  mixed text := 'SELECT count(p.id), count(t.id)
                 FROM (cl_build b LEFT JOIN cl_probe p ON b.id = p.id)
                 LEFT JOIN catalogless.cl_small t ON b.id = t.id' || predicate;
  line text;
  plan text := '';
  matched bigint;
  small bigint;
  optimizer_on boolean;
BEGIN
  FOR line IN EXECUTE 'EXPLAIN (COSTS OFF) ' || source LOOP
    plan := plan || line || E'\n';
  END LOOP;
  IF plan NOT LIKE '%Motion 2:3%' OR plan NOT LIKE '%Anser Bloom Producer%' THEN
    RAISE EXCEPTION 'expected two producers with direct dispatch, got %', plan;
  END IF;
  FOREACH optimizer_on IN ARRAY ARRAY[false, true] LOOP
    EXIT WHEN optimizer_on AND gp_opt_version() LIKE '%without ORCA%';
    PERFORM set_config('optimizer', optimizer_on::text, true);
    plan := '';
    FOR line IN EXECUTE 'EXPLAIN (COSTS OFF) ' || mixed LOOP
      plan := plan || line || E'\n';
    END LOOP;
    IF plan NOT LIKE '%Optimizer: Postgres query optimizer%' OR
       plan NOT LIKE '%Anser Bloom Producer%' OR
       plan NOT LIKE '%Anser Bloom Consumer%' OR plan NOT LIKE '%CataloglessRead%' THEN
      RAISE EXCEPTION 'expected a mixed Anser and catalogless plan, got %', plan;
    END IF;
    EXECUTE mixed INTO matched, small;
    IF matched <> 16000 OR small <> 120 THEN
      RAISE EXCEPTION 'wrong join counts (%, %)', matched, small;
    END IF;
    EXECUTE 'CREATE TEMP TABLE cl_saved WITH (catalogless) AS ' || source ||
            ' DISTRIBUTED BY (id)';
    EXECUTE 'SELECT count(matched) FROM catalogless.cl_saved' INTO matched;
    IF matched <> 16000 THEN
      RAISE EXCEPTION 'wrong match count after CTAS (%)', matched;
    END IF;
    DROP TABLE catalogless.cl_saved;
  END LOOP;
END $$;
ROLLBACK;
