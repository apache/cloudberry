-- A volatile function in a target list must run exactly once per row, no matter
-- how often its result is referenced.
SET optimizer = on;
SET optimizer_trace_fallback = on;
CREATE SCHEMA volatile_project;
SET search_path = volatile_project;
CREATE TABLE t(a int, b int) DISTRIBUTED BY (a);
INSERT INTO t SELECT g, g FROM generate_series(1,10) g;
ANALYZE t;
CREATE SEQUENCE s CACHE 1;

-- Unreferenced results: the function still runs for each of the 10 rows.
SELECT count(*) FROM (SELECT nextval('s') FROM t) x;
SELECT last_value FROM s;
SELECT count(*) FROM (SELECT a, abs(nextval('s')) FROM t) x;
SELECT last_value FROM s;
SELECT c.a FROM (SELECT a, nextval('s') FROM t) c LEFT JOIN t ON c.a = t.b
WHERE c.a <= 3 ORDER BY 1;
SELECT last_value FROM s;
SELECT k FROM (SELECT a % 2 AS k, sum(nextval('s')) FROM t GROUP BY 1) x ORDER BY 1;
SELECT last_value FROM s;
CREATE TABLE ctas AS SELECT a FROM (SELECT a, nextval('s') FROM t) x DISTRIBUTED BY (a);
SELECT last_value FROM s;
INSERT INTO ctas SELECT a FROM (SELECT a, nextval('s') FROM t) x;
SELECT last_value FROM s;
INSERT INTO ctas SELECT a FROM (SELECT a, nextval('s') FROM t) x UNION ALL SELECT b FROM t;
SELECT last_value FROM s;
INSERT INTO ctas SELECT a FROM (SELECT a, sum(nextval('s')) OVER (PARTITION BY a) FROM t) x
UNION ALL SELECT b FROM t;
SELECT last_value FROM s;
SELECT a FROM (SELECT g AS a, random() FROM generate_series(1, 3) g) x;

-- Results that are referenced twice: both references see the same value.
SELECT r1 = r2 AS same, count(*)
FROM (SELECT r AS r1, r AS r2 FROM (SELECT random() AS r FROM t) x) y GROUP BY 1;
CREATE TABLE twice AS
SELECT a, r AS r1, r AS r2 FROM (SELECT a, random() AS r FROM t) x DISTRIBUTED BY (a);
SELECT count(*) FROM twice WHERE r1 <> r2;
CREATE TABLE filtered AS SELECT r FROM
(SELECT random() AS r FROM t t1 JOIN t t2 ON t1.a <> t2.a) x WHERE r < 0.5 DISTRIBUTED RANDOMLY;
SELECT count(*) FROM filtered WHERE r >= 0.5;

SELECT v AS v1, a, v AS v2 FROM (SELECT a, sum(nextval('s') * 0 + a + 100) AS v FROM t GROUP BY a) x ORDER BY a;
SELECT last_value FROM s;
SELECT v AS v1, a, v AS v2 FROM
(SELECT a, sum(nextval('s') * 0 + a + 100) OVER (PARTITION BY a) AS v FROM t) x ORDER BY a;
SELECT last_value FROM s;

-- The function must not run again for each row of a set-returning function, or on
-- each segment after a broadcast.
CREATE TABLE srf AS
SELECT a, r, generate_series(1, 3) AS g FROM (SELECT a, random() AS r FROM t) x DISTRIBUTED BY (a);
SELECT count(*), count(DISTINCT r) FROM srf;
CREATE TABLE srf_volatile AS
SELECT a, r, random() AS r2, generate_series(1, 3) AS g FROM (SELECT a, random() AS r FROM t) x
DISTRIBUTED BY (a);
SELECT count(DISTINCT r) FROM srf_volatile;
SELECT count(DISTINCT r2) FROM srf_volatile;
SELECT g, nextval('s') > 0 AS v FROM (SELECT generate_series(1, 3) AS g FROM t WHERE a < 3) x ORDER BY g;
SELECT last_value FROM s;
-- A window function that isn't used can have a subquery with a volatile function.
SELECT a, count(v) FROM (SELECT a, sum(random()) OVER w AS v,
sum((SELECT nextval('s') FROM t i WHERE i.a = o.a)) OVER w AS u
FROM t o WINDOW w AS (PARTITION BY a ORDER BY b)) x GROUP BY a ORDER BY a;
SELECT last_value FROM s;
CREATE TABLE broadcast AS
SELECT x.a, x.r FROM t LEFT JOIN (SELECT a, random() AS r FROM t) x ON t.b <> x.a
DISTRIBUTED RANDOMLY;
SELECT count(*), count(DISTINCT r) FROM broadcast;

-- The functions of one list run in its order.
SELECT nextval('s') + k AS v1, nextval('s') AS v2, nextval('s') + k AS v3
FROM (SELECT 0 AS k OFFSET 0) x;
SELECT generate_series(nextval('s'), 113) AS g, nextval('s') + k AS v, 1 AS c
FROM (SELECT 0 AS k OFFSET 0) x;

-- Joins, replicated tables and subplans don't change how often the function runs.
CREATE SEQUENCE s2 CACHE 1;
CREATE TABLE rep(k int) DISTRIBUTED REPLICATED;
INSERT INTO rep VALUES (0);
ANALYZE rep;
SELECT count(*) FROM (SELECT a, nextval('s2') FROM t) x
WHERE NOT EXISTS (SELECT 1 FROM t i WHERE i.a = x.a AND i.b <= 3);
SELECT last_value FROM s2;
CREATE TABLE replicated AS
SELECT x.n FROM t LEFT JOIN (SELECT k, nextval('s2') AS n FROM rep) x ON t.a <> x.k
DISTRIBUTED RANDOMLY;
SELECT count(*), count(DISTINCT n) FROM replicated;
SELECT last_value FROM s2;
SELECT count(*) FROM (SELECT b, (SELECT nextval('s2') FROM t i WHERE i.a = o.a) AS v FROM t o) x;
SELECT last_value FROM s2;
CREATE TABLE subplan AS
SELECT v AS v1, v AS v2, v + 1 AS v3
FROM (SELECT (SELECT nextval('s2') FROM t i WHERE i.a = o.a) AS v FROM t o) x WHERE v > 0
DISTRIBUTED RANDOMLY;
SELECT count(*) FROM subplan WHERE v1 = v2 AND v3 = v1 + 1;
SELECT last_value FROM s2;
CREATE TABLE replicated_subplan AS
SELECT x.n FROM t LEFT JOIN
(SELECT k, (SELECT nextval('s2') FROM t i WHERE i.b = r.k + 1) AS n FROM rep r) x ON t.a <> x.k
DISTRIBUTED RANDOMLY;
SELECT count(*), count(DISTINCT n) FROM replicated_subplan;
SELECT last_value FROM s2;
SET optimizer_enable_hashjoin = off;
CREATE TABLE rescan AS
SELECT x.a, x.n FROM srf JOIN (SELECT a, sum(nextval('s2')) AS n FROM t GROUP BY a) x ON srf.a = x.a
DISTRIBUTED BY (a);
RESET optimizer_enable_hashjoin;
SELECT count(*), count(DISTINCT n) FROM rescan;
SELECT last_value FROM s2;
SELECT count(*), count(x.k) FROM t LEFT JOIN (SELECT k FROM rep WHERE nextval('s2') > 0) x ON t.a <> x.k;
SELECT last_value FROM s2;
-- A subquery in CASE only runs for the rows that need it, but one in ANY runs also if it isn't used.
SELECT sum(v) FROM (SELECT CASE WHEN o.a = 1 THEN
(SELECT nextval('s2') * 0 + i.a FROM t i WHERE i.a <= o.a) ELSE 0 END AS v FROM t o) x;
SELECT last_value FROM s2;
SELECT count(r) FROM (SELECT random() AS r,
0 < ANY (SELECT i.b + nextval('s2') FROM t i WHERE i.a = o.a) AS q FROM t o) x;
SELECT last_value FROM s2;
-- It runs in one place only for replicated tables and set-returning functions.
SELECT count(*) FROM t LEFT JOIN
(SELECT k, nextval('s2') FROM rep UNION ALL SELECT k, k FROM rep) x ON t.a <> x.k;
SELECT last_value FROM s2;
SELECT count(*) FROM t LEFT JOIN
(SELECT k, nextval('s2') IN (SELECT r.k FROM rep r WHERE r.k <= o.k) AS q FROM rep o) x ON t.a <> x.k;
SELECT last_value FROM s2;
SELECT count(*) FROM t LEFT JOIN
(SELECT r1.k FROM rep r1 LEFT JOIN rep r2 ON r1.k = r2.k AND r1.k + r2.k + nextval('s2') > 0) x
ON t.a <> x.k;
SELECT last_value FROM s2;
SELECT count(*) FROM t LEFT JOIN
(SELECT r1.k FROM rep r1 FULL JOIN rep r2 ON r1.k = r2.k AND r1.k + r2.k + nextval('s2') > 0) x
ON t.a <> x.k;
SELECT last_value FROM s2;
SELECT count(*) FROM t JOIN
(SELECT g, sum(nextval('s2')) OVER (PARTITION BY g) FROM generate_series(1, 10) g) x ON t.a = x.g;
SELECT last_value FROM s2;
-- An aggregate with a volatile function stays above the join, which removes rows here.
CREATE TABLE fact AS SELECT g % 10 AS k FROM generate_series(1, 1000) g DISTRIBUTED BY (k);
CREATE TABLE dim(k int PRIMARY KEY) DISTRIBUTED BY (k);
INSERT INTO dim SELECT generate_series(0, 7);
ANALYZE fact;
ANALYZE dim;
SELECT count(*) FROM
(SELECT f.k, sum(nextval('s2')) FROM fact f JOIN dim d ON f.k = d.k GROUP BY f.k) x;
SELECT last_value FROM s2;

-- Unused stable and immutable functions are still removed. ntile(0) is an error.
CREATE TABLE unused_window AS
SELECT a AS a1, a AS a2, v FROM (SELECT a, sum(random()) OVER w AS v, ntile(0) OVER w FROM t
WINDOW w AS (ORDER BY a)) x DISTRIBUTED BY (a1);
SELECT count(*) FROM unused_window;
EXPLAIN (VERBOSE, COSTS OFF) SELECT a FROM (SELECT a, now(), abs(b) FROM t) x;

SET client_min_messages = warning;
DROP SCHEMA volatile_project CASCADE;
RESET client_min_messages;
RESET search_path;
RESET optimizer_trace_fallback;
RESET optimizer;
