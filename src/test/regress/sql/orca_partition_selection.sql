-- Dynamic partition elimination (DPE) must not remove rows that a window
-- function needs.
SET optimizer = on;
SET optimizer_trace_fallback = on;
CREATE SCHEMA orca_partition_selection;
SET search_path = orca_partition_selection;
CREATE TABLE pt1(k int, c int, v int) DISTRIBUTED BY (c)
PARTITION BY RANGE (k) (START (0) END (40) EVERY (10));
CREATE TABLE dim(k int, v int) DISTRIBUTED BY (v);
INSERT INTO pt1 SELECT g % 40, g % 7, g FROM generate_series(0, 399) g;
INSERT INTO dim VALUES (35, 1);
ANALYZE pt1;
ANALYZE dim;

-- The window function needs the rows from all partitions of pt1.
EXPLAIN (COSTS OFF)
SELECT sum(r), min(r), max(r) FROM
(SELECT k, row_number() OVER (PARTITION BY c ORDER BY v) r FROM pt1) x JOIN dim USING (k);
SELECT sum(r), min(r), max(r) FROM
(SELECT k, row_number() OVER (PARTITION BY c ORDER BY v) r FROM pt1) x JOIN dim USING (k);
SELECT n, count(*) FROM
(SELECT k, count(*) OVER (PARTITION BY c) n FROM pt1) x JOIN dim USING (k) GROUP BY n ORDER BY n;

SELECT sum(n) FROM
(SELECT k, count(*) OVER () n FROM pt1) x JOIN dim USING (k);
SELECT sum(n) FROM
(SELECT k, count(*) OVER (PARTITION BY c, k % 2) n FROM pt1) x JOIN dim USING (k);

-- DPE is possible if the partition key is part of the PARTITION BY clause.
EXPLAIN (COSTS OFF)
SELECT sum(r), min(r), max(r) FROM
(SELECT k, row_number() OVER (PARTITION BY c, k ORDER BY v) r FROM pt1) x JOIN dim USING (k);
SELECT sum(r), min(r), max(r) FROM
(SELECT k, row_number() OVER (PARTITION BY c, k ORDER BY v) r FROM pt1) x JOIN dim USING (k);

-- The same if the partition key is a column of a UNION ALL.
CREATE TABLE pt3(k int, v int) DISTRIBUTED BY (k)
PARTITION BY RANGE (k) (START (0) END (40) EVERY (10));
INSERT INTO pt3 SELECT g % 40, g FROM generate_series(0, 399) g;
ANALYZE pt3;
EXPLAIN (COSTS OFF)
SELECT sum(r), count(*) FROM
(SELECT k, row_number() OVER (PARTITION BY k ORDER BY v) r FROM
(SELECT k, v FROM pt3 UNION ALL SELECT k, v FROM pt3) u) x JOIN dim USING (k);
SELECT sum(r), count(*) FROM
(SELECT k, row_number() OVER (PARTITION BY k ORDER BY v) r FROM
(SELECT k, v FROM pt3 UNION ALL SELECT k, v FROM pt3) u) x JOIN dim USING (k);

-- A CTE with a partitioned table and two references must not be inlined, also if
-- the table can't be pruned from above the CTE.
SET optimizer_cte_inlining = on;
SET optimizer_cte_inlining_bound = 100;
EXPLAIN (COSTS OFF)
WITH w AS (SELECT c, row_number() OVER (PARTITION BY c ORDER BY v) r FROM pt1)
SELECT count(*), sum(x.r + y.r) FROM w x JOIN w y ON x.c = y.c;
WITH w AS (SELECT c, row_number() OVER (PARTITION BY c ORDER BY v) r FROM pt1)
SELECT count(*), sum(x.r + y.r) FROM w x JOIN w y ON x.c = y.c;
RESET optimizer_cte_inlining;
RESET optimizer_cte_inlining_bound;

SET client_min_messages = warning;
DROP SCHEMA orca_partition_selection CASCADE;
RESET client_min_messages;
RESET search_path;
RESET optimizer_trace_fallback;
RESET optimizer;
