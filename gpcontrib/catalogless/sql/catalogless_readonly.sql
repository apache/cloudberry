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

\pset format unaligned
\pset tuples_only on
SET optimizer = off;
SET catalogless.enable = on;
BEGIN;
-- Prepare a write to a real table before creating a session namesake.
CREATE TABLE public.ci(id int) DISTRIBUTED BY (id);
PREPARE ci_cached(int) AS INSERT INTO ci VALUES ($1);
EXECUTE ci_cached(1);
CREATE TEMP TABLE ci WITH (catalogless) AS SELECT 7 AS id DISTRIBUTED BY (id);
-- Both a fresh write and a prepared one still use the catalog.
SAVEPOINT catalog_target;
INSERT INTO ci VALUES (2);
EXECUTE ci_cached(3);
SELECT array_agg(id ORDER BY id) FROM ci;
SELECT id FROM catalogless.ci;
ROLLBACK TO catalog_target;
-- With only the session result left, all write targets are missing.
SAVEPOINT no_catalog;
DROP TABLE public.ci;
SAVEPOINT writes;
INSERT INTO ci VALUES (2);
ROLLBACK TO writes;
INSERT INTO catalogless.ci DEFAULT VALUES;
ROLLBACK TO writes;
INSERT INTO catalogless.ci SELECT * FROM catalogless.ci;
ROLLBACK TO writes;
INSERT INTO catalogless.ci (id) VALUES (3) RETURNING id;
ROLLBACK TO writes;
PREPARE ci_invalid(int) AS INSERT INTO catalogless.ci VALUES ($1);
ROLLBACK TO writes;
EXECUTE ci_cached(4);
ROLLBACK TO writes;
EXPLAIN ANALYZE INSERT INTO catalogless.ci SELECT 1 / 0;
ROLLBACK TO writes;
WITH changed AS (INSERT INTO catalogless.ci VALUES (5) RETURNING id) SELECT * FROM changed;
ROLLBACK TO writes;
RELEASE writes;
-- Coordinator-side SPI must enforce the same rule for static and dynamic SQL.
DO $$
BEGIN
  BEGIN
    INSERT INTO catalogless.ci VALUES (8);
    RAISE EXCEPTION 'SPI wrote to a read-only result';
  EXCEPTION WHEN undefined_table THEN NULL;
  END;
  BEGIN
    EXECUTE 'INSERT INTO catalogless.ci VALUES (9)';
    RAISE EXCEPTION 'dynamic SPI bypassed the name guard';
  EXCEPTION WHEN undefined_table THEN NULL;
  END;
  IF (SELECT array_agg(id) FROM catalogless.ci) IS DISTINCT FROM ARRAY[7] THEN
    RAISE EXCEPTION 'a rejected write changed a table';
  END IF;
END $$;
-- Reading a result to write a catalog table is still legal.
ROLLBACK TO no_catalog;
INSERT INTO public.ci SELECT * FROM catalogless.ci;
SELECT array_agg(id ORDER BY id) FROM public.ci;
DROP TABLE catalogless.ci;
EXECUTE ci_cached(10);
SELECT array_agg(id ORDER BY id) FROM public.ci;
DEALLOCATE ci_cached;
ROLLBACK;
RESET catalogless.enable;
RESET optimizer;
