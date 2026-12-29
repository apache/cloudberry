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

-- Catalogless CTAS: no catalog objects and session-local shared stores.
SET optimizer = off;
SELECT boot_val = 'off' AS disabled_by_default
FROM pg_settings WHERE name = 'catalogless.enable';
SET catalogless.enable = off;
BEGIN;
CREATE TEMP TABLE cl_disabled WITH (catalogless) AS SELECT 1 AS id DISTRIBUTED BY (id);
ROLLBACK;
SET catalogless.enable = on;
BEGIN;
CREATE TEMP TABLE cl_heap AS
  SELECT g AS id, g % 13 AS k, repeat('payload', 2) AS payload
  FROM generate_series(1,10000) g DISTRIBUTED BY (id);
SELECT (SELECT count(*) FROM pg_class) AS c,
       (SELECT count(*) FROM pg_attribute) AS a,
       (SELECT count(*) FROM pg_type) AS t,
       (SELECT count(*) FROM pg_depend) AS d
\gset before_
CREATE TEMP TABLE cl_result WITH (catalogless) AS
  SELECT * FROM cl_heap DISTRIBUTED BY (id);
SELECT count(*) = 10000 AS rows_ok, sum(id) = 50005000 AS sum_ok
FROM catalogless.cl_result;
SELECT (SELECT count(*) FROM pg_class) = :before_c AS class_unchanged,
       (SELECT count(*) FROM pg_attribute) = :before_a AS attributes_unchanged,
       (SELECT count(*) FROM pg_type) = :before_t AS types_unchanged,
       (SELECT count(*) FROM pg_depend) = :before_d AS dependencies_unchanged;
SELECT count(*) = 0 AS no_segment_catalog_rows
  FROM gp_dist_random('pg_class') WHERE relname = 'cl_result';
SELECT count(*) = 10000 AS join_ok FROM catalogless.cl_result JOIN cl_heap USING (id);
SELECT count(*) = 10000 AS self_join_ok FROM catalogless.cl_result a JOIN catalogless.cl_result b USING (id);
-- Correlated predicates must be evaluated after collecting all segments.
SELECT count(*) = 0 AS correlated_ok FROM (
  SELECT a.k, (SELECT count(*) FROM catalogless.cl_result b WHERE b.k=a.k) AS n
  FROM (SELECT DISTINCT k FROM catalogless.cl_result) a
  EXCEPT
  SELECT k, count(*) FROM cl_heap GROUP BY k
) differences;
SELECT count(*) = 0 AS lateral_ok FROM (
  SELECT a.k, b.n FROM (SELECT DISTINCT k FROM catalogless.cl_result) a
    CROSS JOIN LATERAL (SELECT count(*) AS n FROM catalogless.cl_result b WHERE b.k=a.k) b
  EXCEPT
  SELECT k, count(*) FROM cl_heap GROUP BY k
) differences;
CREATE TEMP TABLE cl_same WITH (catalogless) AS
  SELECT * FROM catalogless.cl_result DISTRIBUTED BY (id);
SELECT count(*) = 10000 AS colocated_ctas_ok FROM catalogless.cl_same;
CREATE TEMP TABLE cl_random WITH (catalogless) AS
  SELECT * FROM catalogless.cl_result DISTRIBUTED RANDOMLY;
CREATE TEMP TABLE cl_replicated WITH (catalogless) AS
  SELECT * FROM catalogless.cl_result WHERE id <= 100 DISTRIBUTED REPLICATED;
SELECT count(*) = 10000 AS random_ok FROM catalogless.cl_random;
SELECT count(*) = 100 AS replicated_ok FROM catalogless.cl_replicated;
SELECT count(*) = 100 AS replicated_join_ok
  FROM catalogless.cl_result JOIN catalogless.cl_replicated USING (id);
WITH cl_result AS (SELECT 42 AS id) SELECT * FROM cl_result;
SELECT count(*) = 10000 AS qualified_ok FROM catalogless.cl_result;
SELECT row_to_json(t) FROM catalogless.cl_replicated t WHERE id=1;
PREPARE cl_read AS SELECT count(*) FROM catalogless.cl_result;
EXECUTE cl_read;
DECLARE cl_cursor CURSOR FOR SELECT id FROM catalogless.cl_result ORDER BY id;
FETCH 3 FROM cl_cursor;
CLOSE cl_cursor;
DROP TABLE catalogless.cl_result;
CREATE TEMP TABLE cl_result WITH (catalogless) ON COMMIT DROP AS SELECT 7 AS id DISTRIBUTED BY (id);
EXECUTE cl_read;
DEALLOCATE cl_read;
COMMIT;
SELECT * FROM catalogless.cl_result;

-- Protect the files while a cursor holds a result, including before FETCH.
BEGIN;
CREATE TEMP TABLE cl_pinned WITH (catalogless) AS
SELECT g AS id FROM generate_series(1,6) g DISTRIBUTED BY (id);
DECLARE cl_pin_a CURSOR FOR SELECT sum(id) FROM catalogless.cl_pinned;
DECLARE cl_pin_b CURSOR FOR SELECT id FROM catalogless.cl_pinned ORDER BY id;
-- The savepoint lets the test recover from active-reader protection.
SAVEPOINT pinned;
DROP TABLE catalogless.cl_pinned;
ROLLBACK TO pinned;
FETCH ALL FROM cl_pin_a;
CLOSE cl_pin_a;
FETCH 2 FROM cl_pin_b;
DROP TABLE catalogless.cl_pinned;
ROLLBACK TO pinned;
MOVE ALL IN cl_pin_b;
CLOSE cl_pin_b;
RELEASE pinned;
DROP TABLE catalogless.cl_pinned;
CREATE TEMP TABLE cl_pinned WITH (catalogless) AS SELECT 7 AS id DISTRIBUTED BY (id);
SELECT * FROM catalogless.cl_pinned;
DROP TABLE catalogless.cl_pinned;
COMMIT;

-- A failed scan/aborted cursor must release its references before a later DROP.
BEGIN;
CREATE TEMP TABLE cl_failed_scan WITH (catalogless) AS SELECT 1 AS id DISTRIBUTED BY (id);
SAVEPOINT scan_error;
DECLARE cl_error_cursor CURSOR FOR SELECT 1 / (id - id) FROM catalogless.cl_failed_scan;
FETCH ALL FROM cl_error_cursor;
ROLLBACK TO scan_error;
RELEASE scan_error;
DROP TABLE catalogless.cl_failed_scan;
COMMIT;

-- Dispatch QD-resolved identities even for a result using only one segment.
BEGIN;
SET LOCAL client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS gp_debug_numsegments;
SELECT gp_debug_set_create_table_default_numsegments(1);
CREATE TEMP TABLE cl_partial WITH (catalogless) AS
SELECT g AS id FROM generate_series(1,11) g DISTRIBUTED BY (id);
SELECT gp_debug_reset_create_table_default_numsegments();
SELECT count(*) = 11 AS partial_policy_ok FROM catalogless.cl_partial;
CREATE TEMP TABLE cl_drop_heap(id int) DISTRIBUTED BY (id);
-- Repeated catalogless targets and mixed catalog/catalogless DROP are valid.
DROP TABLE catalogless.cl_partial, catalogless.cl_partial, cl_drop_heap;
CREATE TEMP TABLE cl_partial WITH (catalogless) AS SELECT 12 AS id DISTRIBUTED BY (id);
DROP TABLE IF EXISTS cl_missing, catalogless.cl_partial;
ROLLBACK;

-- Result values own their TOAST data, independently of the source relation.
BEGIN;
CREATE TEMP TABLE cl_toast_source(id int, payload text) DISTRIBUTED BY (id);
ALTER TABLE cl_toast_source ALTER COLUMN payload SET STORAGE EXTERNAL;
INSERT INTO cl_toast_source
SELECT id, (SELECT string_agg(md5(g::text), '') FROM generate_series(1,2000) g)
FROM generate_series(1,10) id;
CREATE TEMP TABLE cl_toast WITH (catalogless) AS
SELECT * FROM cl_toast_source DISTRIBUTED BY (id);
TRUNCATE cl_toast_source;
SELECT count(*) = 10 AS toast_count_ok,
       min(length(payload)) = 64000 AS toast_length_ok,
       count(DISTINCT md5(payload)) = 1 AS toast_checksum_ok FROM catalogless.cl_toast;
ROLLBACK;
SELECT * FROM catalogless.cl_toast;

-- Validate CTAS metadata before creating files or registry entries.
BEGIN;
SAVEPOINT validation;
CREATE TEMP TABLE cl_duplicate WITH (catalogless) AS SELECT 1 AS a, 2 AS a DISTRIBUTED RANDOMLY;
ROLLBACK TO validation;
CREATE TEMP TABLE cl_badoption WITH (catalogless, made_up_option=123) AS SELECT 1 AS a DISTRIBUTED RANDOMLY;
ROLLBACK TO validation;

CREATE TEMP TABLE cl_subxact WITH (catalogless) AS SELECT 1 AS id DISTRIBUTED RANDOMLY;
ROLLBACK TO validation;
RELEASE validation;
CREATE TEMP TABLE cl_readonly WITH (catalogless) AS SELECT 1 AS id DISTRIBUTED RANDOMLY;
SAVEPOINT dml;
INSERT INTO catalogless.cl_readonly VALUES (2);
ROLLBACK TO dml;
UPDATE catalogless.cl_readonly SET id=2;
ROLLBACK TO dml;
DELETE FROM catalogless.cl_readonly;
ROLLBACK TO dml;
TRUNCATE catalogless.cl_readonly;
ROLLBACK TO dml;
CREATE INDEX ON catalogless.cl_readonly(id);
ROLLBACK TO dml;
CREATE TEMP VIEW cl_view AS SELECT * FROM catalogless.cl_readonly;
ROLLBACK TO dml;
SELECT * FROM catalogless.cl_readonly FOR UPDATE;
ROLLBACK TO dml;
RELEASE dml;
SELECT * FROM catalogless.cl_readonly;
ROLLBACK;
-- Types without catalog dependencies must be rejected before they can dangle.
BEGIN;
CREATE TYPE cl_enum AS ENUM ('a', 'b');
CREATE TEMP TABLE cl_custom_type WITH (catalogless) AS
  SELECT 'a'::cl_enum AS v DISTRIBUTED RANDOMLY;
ROLLBACK;
RESET optimizer;
RESET catalogless.enable;
