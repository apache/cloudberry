-- A functional dependency of one child, e.g. between the grouping column and
-- the aggregate, doesn't hold for the result of a union. It also doesn't hold
-- for an outer join if the grouping column can be NULL. ORCA must not use it to
-- remove sort columns from an aggregate above the union or join.
SET optimizer = on;
SET optimizer_trace_fallback = on;
CREATE SCHEMA orca_functional_dependencies;
SET search_path = orca_functional_dependencies;
CREATE TABLE t1(a int, b int) DISTRIBUTED RANDOMLY;
CREATE TABLE t2(a int, b int) DISTRIBUTED BY (b);
INSERT INTO t1 SELECT g % 10, g FROM generate_series(1, 40) g;
INSERT INTO t2 SELECT 1 + g % 2, g % 7 FROM generate_series(1, 200) g;
ANALYZE t1;
ANALYZE t2;

EXPLAIN (COSTS OFF)
SELECT a, count(*) FROM t1 GROUP BY a UNION SELECT a, b FROM t2;
SELECT a, count(*) FROM t1 GROUP BY a UNION SELECT a, b FROM t2;
SELECT a, b FROM (SELECT a, count(*) b FROM t1 GROUP BY a UNION ALL SELECT a, b FROM t2) x
GROUP BY a, b;

-- NULL is a group of t3 with 1 row, and also stands for the unmatched rows of t4.
CREATE TABLE t3(a int, b int) DISTRIBUTED BY (a);
CREATE TABLE t4(a int) DISTRIBUTED RANDOMLY;
INSERT INTO t3 VALUES (NULL, 1), (5, 1), (5, 2);
INSERT INTO t4 SELECT CASE WHEN g % 2 = 0 THEN 1 ELSE 100 + g END FROM generate_series(1, 400) g;
ANALYZE t3;
ANALYZE t4;
SET optimizer_enable_hashagg = off;
SELECT a, n, count(*) OVER (PARTITION BY a) FROM (SELECT x.a, x.n FROM t4
LEFT JOIN (SELECT a, count(*) n FROM t3 GROUP BY a) x ON t4.a = x.n GROUP BY x.a, x.n) y;
SELECT a, n, count(*) OVER (PARTITION BY a) FROM (SELECT x.a, x.n FROM t4
FULL JOIN (SELECT a, count(*) n FROM t3 GROUP BY a) x ON t4.a = x.n GROUP BY x.a, x.n) y;
RESET optimizer_enable_hashagg;
-- Both sides of a FULL JOIN can have an unmatched row, even if each of them has at
-- most one row, or if NULL is a key of each of them.
SELECT DISTINCT x.a, y.a FROM (SELECT a FROM t3 GROUP BY a) x
FULL JOIN (SELECT a FROM t3 GROUP BY a) y ON x.a = y.a;
SELECT DISTINCT x.m, y.m FROM (SELECT max(a) m FROM t3 WHERE a > 5) x
FULL JOIN (SELECT max(a) m FROM t3 WHERE a > 5) y ON x.m = y.m;
SELECT (SELECT x.m FROM (SELECT max(a) m FROM t3) x
FULL JOIN (SELECT max(b) m FROM t3) y ON x.m = y.m);

SET client_min_messages = warning;
DROP SCHEMA orca_functional_dependencies CASCADE;
RESET client_min_messages;
RESET search_path;
RESET optimizer_trace_fallback;
RESET optimizer;
