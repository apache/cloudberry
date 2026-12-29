--
-- Test foreign-data wrapper and server management. Cloudberry MPP specific
--

-- start_ignore
DROP SERVER s0 CASCADE;
DROP SERVER s1 CASCADE;
DROP FOREIGN DATA WRAPPER dummy CASCADE;
-- end_ignore

CREATE FOREIGN DATA WRAPPER dummy OPTIONS (mpp_execute 'coordinator');;
COMMENT ON FOREIGN DATA WRAPPER dummy IS 'useless';
ALTER FOREIGN DATA WRAPPER dummy OPTIONS (SET mpp_execute 'all segments');

-- CREATE FOREIGN TABLE
CREATE SERVER s0 FOREIGN DATA WRAPPER dummy;
CREATE FOREIGN TABLE ft2 (
	c1 int
) SERVER s0 OPTIONS (delimiter ',', mpp_execute 'a');           -- ERROR
CREATE FOREIGN TABLE ft2 (
	c1 int
) SERVER s0 OPTIONS (delimiter ',', mpp_execute 'any');
\d+ ft2
CREATE FOREIGN TABLE ft3 (
	c1 int
) SERVER s0 OPTIONS (delimiter ',', mpp_execute 'master');
CREATE FOREIGN TABLE ft4 (
	c1 int
) SERVER s0 OPTIONS (delimiter ',', mpp_execute 'all segments');

-- Test num_segments option
CREATE SERVER s1 FOREIGN DATA WRAPPER dummy OPTIONS (num_segments '3');
CREATE FOREIGN TABLE ft5 (
       c1 int
) SERVER s1 OPTIONS (delimiter ',', mpp_execute 'all segments', num_segments '5');
\d+ ft5

-- CREATE FOREIGN TABLE LIKE
CREATE TABLE ft_source_table(a INT, b INT, c INT) DISTRIBUTED BY (b);
CREATE FOREIGN TABLE ft_like (LIKE ft_source_table) SERVER s0; 
\d+ ft_like
-- shoule be null
SELECT * FROM gp_distribution_policy WHERE localoid = 'ft_like'::regclass::oid;
CREATE FOREIGN TABLE ft_like1 (LIKE ft_source_table) SERVER s0
OPTIONS (delimiter ',', mpp_execute 'all segments', num_segments '3');
\d+ ft_like1
SELECT * FROM gp_distribution_policy WHERE localoid = 'ft_like1'::regclass::oid;

DROP TABLE ft_source_table;
DROP FOREIGN TABLE ft_like;
DROP FOREIGN TABLE ft_like1;

--start_ignore
DROP FOREIGN DATA WRAPPER dummy CASCADE;
--end_ignore

-- Two-stage aggregation on foreign tables with foreign segments: keep local
-- partial AggPaths and pushed-down ForeignPaths isolated so neither corrupts
-- the other's Aggref->aggsplit, resolve combining Aggrefs across Sort, Motion,
-- and HAVING quals, and skip pushdown for aggregates whose final output does
-- not match a wire-safe transition state or that use DISTINCT.
SET optimizer = off;

-- start_ignore
CREATE EXTENSION IF NOT EXISTS postgres_fdw;
DO $d$
BEGIN
    EXECUTE $$CREATE SERVER fseg_agg_srv1 FOREIGN DATA WRAPPER postgres_fdw
        OPTIONS (dbname '$$||current_database()||$$',
                 port '$$||current_setting('port')||$$')$$;
    EXECUTE $$CREATE SERVER fseg_agg_srv2 FOREIGN DATA WRAPPER postgres_fdw
        OPTIONS (dbname '$$||current_database()||$$',
                 port '$$||current_setting('port')||$$')$$;
END;
$d$;
CREATE USER MAPPING FOR CURRENT_USER SERVER fseg_agg_srv1;
CREATE USER MAPPING FOR CURRENT_USER SERVER fseg_agg_srv2;
-- end_ignore

CREATE SCHEMA fseg_agg_test;
SET search_path = fseg_agg_test, public;
CREATE TABLE remote_t (a int, b text, c bigint) DISTRIBUTED BY (a);
INSERT INTO remote_t
SELECT g, CASE WHEN g <= 5 THEN 'lo' ELSE 'hi' END, g::bigint
FROM generate_series(1, 10) g;

CREATE FOREIGN TABLE ft (a int, b text, c bigint) SERVER fseg_agg_srv1
    OPTIONS (schema_name 'fseg_agg_test', table_name 'remote_t', mpp_execute 'all segments');
ADD FOREIGN SEGMENT FROM SERVER fseg_agg_srv1 INTO ft;
ADD FOREIGN SEGMENT FROM SERVER fseg_agg_srv2 INTO ft;

-- LIMIT picks a local Partial GroupAggregate even though ForeignPath is cheapest_total_path.
EXPLAIN (COSTS OFF)
SELECT a, count(*) FROM ft GROUP BY a LIMIT 2;
SELECT a, count(*) FROM ft GROUP BY a LIMIT 2;

-- Finalize GroupAggregate over Motion -> Sort -> ForeignScan.
SET enable_hashagg = off;
EXPLAIN (COSTS OFF)
SELECT a, count(*) FROM ft GROUP BY a;
SELECT a, count(*) FROM ft GROUP BY a;
RESET enable_hashagg;

-- HAVING over pushed-down foreign aggregate (hashed and sorted over Sort -> Motion -> ForeignScan).
EXPLAIN (COSTS OFF)
SELECT a, count(*) FROM ft WHERE a <= 3 GROUP BY a HAVING count(*) > 1 ORDER BY a;
SELECT a, count(*) FROM ft WHERE a <= 3 GROUP BY a HAVING count(*) > 1 ORDER BY a;

SET enable_hashagg = off;
EXPLAIN (COSTS OFF)
SELECT a, count(*) FROM ft WHERE a <= 3 GROUP BY a HAVING count(*) > 1 ORDER BY a;
SELECT a, count(*) FROM ft WHERE a <= 3 GROUP BY a HAVING count(*) > 1 ORDER BY a;
RESET enable_hashagg;

-- Aggregates with aggfinalfn / INTERNALOID transtype must not be pushed down.
EXPLAIN (COSTS OFF, VERBOSE)
SELECT avg(a) FROM ft;
SELECT avg(a), sum(c) FROM ft;

EXPLAIN (COSTS OFF)
SELECT b, avg(a), sum(c) FROM ft GROUP BY b ORDER BY b;
SELECT b, avg(a), sum(c) FROM ft GROUP BY b ORDER BY b;

SELECT b FROM ft GROUP BY b HAVING avg(a) > 5 ORDER BY b;

-- DISTINCT aggregates must not be pushed down to individual foreign segments.
SELECT count(DISTINCT a) FROM ft;
SELECT b, count(DISTINCT a) FROM ft GROUP BY b ORDER BY b;

-- Pruned redundant GROUP BY columns must skip foreign aggregate pushdown so
-- postgres_fdw does not fail deparsing parse->groupClause against the partial
-- targetlist.
EXPLAIN (COSTS OFF)
SELECT a, count(*) FROM ft WHERE a = 100 GROUP BY a;
SELECT a, count(*) FROM ft WHERE a = 100 GROUP BY a;
SELECT a, count(*) FROM ft WHERE a = 1 GROUP BY a;

EXPLAIN (COSTS OFF)
SELECT 5, count(*) FROM ft GROUP BY 1;
SELECT 5, count(*) FROM ft GROUP BY 1;

SELECT a, c, count(*) FROM ft WHERE a = c AND a <= 2 GROUP BY a, c ORDER BY a;

-- Cleanup
DROP FOREIGN TABLE ft;
DROP TABLE remote_t;
RESET search_path;
DROP SCHEMA fseg_agg_test;
DROP USER MAPPING FOR CURRENT_USER SERVER fseg_agg_srv1;
DROP USER MAPPING FOR CURRENT_USER SERVER fseg_agg_srv2;
DROP SERVER fseg_agg_srv1, fseg_agg_srv2;
DROP EXTENSION postgres_fdw;
RESET optimizer;
