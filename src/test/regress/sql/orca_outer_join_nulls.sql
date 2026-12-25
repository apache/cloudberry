-- An outer join adds rows with NULLs for the columns of its nullable side. These
-- rows can be on any segment, so ORCA must not assume that they are colocated, or
-- that they are on the segment of an expression over these columns.
SET optimizer = on;
SET optimizer_trace_fallback = on;
CREATE SCHEMA orca_outer_join_nulls;
SET search_path = orca_outer_join_nulls;
CREATE TABLE t(a int, b int) DISTRIBUTED BY (a);
INSERT INTO t SELECT g, g FROM generate_series(1, 30) g;
ANALYZE t;

EXPLAIN (COSTS OFF)
SELECT r.a, count(*) FROM t l LEFT JOIN t r ON l.a = r.a AND l.b < r.b GROUP BY r.a;
SELECT r.a, count(*) FROM t l LEFT JOIN t r ON l.a = r.a AND l.b < r.b GROUP BY r.a;
SELECT l.a, count(*) FROM t l RIGHT JOIN t r ON l.a = r.a AND l.b < r.b GROUP BY l.a;
SELECT DISTINCT r.a FROM t l LEFT JOIN t r ON l.a = r.a AND l.b < r.b;
SELECT DISTINCT n FROM
(SELECT count(*) OVER (PARTITION BY r.a) n FROM t l LEFT JOIN t r ON l.a = r.a AND l.b < r.b) x;

SELECT l.a, count(*) FROM t l FULL JOIN t r ON l.a = r.a AND l.b < r.b WHERE l.a IS NULL GROUP BY l.a;

-- The NULLs must also be on the correct segment if a table stores them.
CREATE TABLE copy(a int) DISTRIBUTED BY (a);
INSERT INTO copy SELECT r.a FROM t l LEFT JOIN t r ON l.a = r.a AND l.b < r.b;
SELECT count(*) FROM copy WHERE a IS NULL;

-- An expression can be not NULL for a NULL-extended row, but that row isn't on
-- the segment of the expression's value.
CREATE TABLE t5(a int) DISTRIBUTED BY (a);
INSERT INTO t5 SELECT generate_series(1, 5);
ANALYZE t5;
EXPLAIN (COSTS OFF)
SELECT count(*), count(x.a) FROM t l LEFT JOIN t5 r ON l.a = coalesce(r.a, 1)
LEFT JOIN t5 x ON x.a = coalesce(r.a, 1);
SELECT count(*), count(x.a) FROM t l LEFT JOIN t5 r ON l.a = coalesce(r.a, 1)
LEFT JOIN t5 x ON x.a = coalesce(r.a, 1);
SELECT count(*), count(x.a) FROM t l FULL JOIN t5 r ON l.a = coalesce(r.a, 1)
LEFT JOIN t5 x ON x.a = coalesce(r.a, 1);

-- The rows with NULLs match if the join above is IS NOT DISTINCT FROM.
CREATE TABLE tn(b int, n int) DISTRIBUTED BY (n);
INSERT INTO tn SELECT g % 30 + 1, NULL FROM generate_series(1, 3000) g;
ANALYZE tn;
SELECT count(l.a) FROM tn LEFT JOIN (t l LEFT JOIN t r ON l.a = r.a AND l.b < r.b)
ON tn.n IS NOT DISTINCT FROM r.a AND tn.b IS NOT DISTINCT FROM l.a;

-- The NULLs of one child of a UNION ALL can be on any segment.
SELECT a, sum(b) FROM
(SELECT a, b FROM t UNION ALL SELECT r.a, l.a FROM t l LEFT JOIN t r ON l.a = r.a AND l.b < r.b) u
GROUP BY a HAVING sum(b) > 30;
SELECT a, sum(b) FROM
(SELECT r.a, l.a FROM t l LEFT JOIN t r ON l.a = r.a AND l.b < r.b UNION ALL SELECT a, b FROM t) u(a, b)
GROUP BY a HAVING sum(b) > 30;

-- A UNION ALL can only use a child's distribution key if all of its columns are in the
-- output, and only once if a column is there twice. All groups have two rows.
CREATE TABLE t1(k int, x int, y int) DISTRIBUTED BY (k);
CREATE TABLE t2(a int, b int) DISTRIBUTED BY (a, b);
INSERT INTO t1 SELECT g, 0, 0 FROM generate_series(1, 1000) g;
INSERT INTO t2 SELECT g, g FROM generate_series(1, 1000) g;
ANALYZE t1;
ANALYZE t2;
SELECT k, count(*), sum(x), sum(y) FROM
(SELECT k, x, y FROM t1 UNION ALL SELECT r.a, l.a, l.b FROM t2 l JOIN t2 r ON l.a = r.a AND l.b = r.b) u
GROUP BY k HAVING count(*) <> 2;
SELECT a, b, count(*) FROM (SELECT a, b FROM t2 UNION ALL SELECT k, k FROM t1) u
GROUP BY a, b HAVING count(*) <> 2;

SET client_min_messages = warning;
DROP SCHEMA orca_outer_join_nulls CASCADE;
RESET client_min_messages;
RESET search_path;
RESET optimizer_trace_fallback;
RESET optimizer;
