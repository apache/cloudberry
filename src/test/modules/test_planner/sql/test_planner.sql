-- start_matchsubs
-- # Remove all successful
-- m/INFO:  Success.*\.c:\d+/
-- s/\d+/###/
-- end_matchsubs

--start_ignore
CREATE EXTENSION IF NOT EXISTS test_planner;
--end_ignore

SELECT test_planner();

CREATE SCHEMA test_targetlist_origins;
SET search_path TO test_targetlist_origins, public;

CREATE TABLE tab_origin (a numeric(38,4) NOT NULL, b int NOT NULL) DISTRIBUTED BY (a);
CREATE TABLE tab_origin_other (a numeric(38,4) NOT NULL, c text NOT NULL) DISTRIBUTED BY (a);
CREATE VIEW view_origin AS SELECT a, b FROM tab_origin;
CREATE TABLE part_origin (a int NOT NULL, b int NOT NULL)
    DISTRIBUTED BY (a) PARTITION BY RANGE (a);
CREATE TABLE part_origin_1 PARTITION OF part_origin FOR VALUES FROM (0) TO (10);
CREATE TABLE part_origin_2 PARTITION OF part_origin FOR VALUES FROM (10) TO (20);
CREATE TABLE tab_origin_dropped (x int, a int NOT NULL, b int NOT NULL) DISTRIBUTED BY (a);
ALTER TABLE tab_origin_dropped DROP COLUMN x;
ANALYZE tab_origin, tab_origin_other, part_origin, tab_origin_dropped;

SET optimizer = on;

SELECT * FROM get_plan_targetlist_origins(
    'SELECT * FROM tab_origin WHERE 1=0'
);

SELECT * FROM get_plan_targetlist_origins(
    'SELECT a, a + 1 AS expr_col, 42 AS const_col, b AS b_alias FROM tab_origin WHERE 1=0 ORDER BY b + 1'
);

SELECT * FROM get_plan_targetlist_origins(
    'SELECT a, b FROM tab_origin WHERE a > 10 AND a < 5'
);

SELECT * FROM get_plan_targetlist_origins(
    'SELECT t1.a, t2.c FROM tab_origin t1 JOIN tab_origin_other t2 ON t1.a = t2.a WHERE 1=0'
);

SELECT * FROM get_plan_targetlist_origins(
    'SELECT a, t1.b, t2.c FROM tab_origin t1 JOIN tab_origin_other t2 USING (a)'
);

SELECT * FROM get_plan_targetlist_origins(
    'SELECT a, t1.b, t2.c FROM tab_origin t1 FULL JOIN tab_origin_other t2 USING (a) WHERE 1=0'
);

SELECT * FROM get_plan_targetlist_origins(
    'SELECT a, b FROM view_origin WHERE 1=0'
);

SELECT * FROM get_plan_targetlist_origins(
    'SELECT a, b FROM (SELECT a, b FROM tab_origin) s WHERE 1=0'
);

SELECT * FROM get_plan_targetlist_origins(
    'WITH c AS (SELECT a, b FROM tab_origin) SELECT a, b FROM c WHERE 1=0'
);

SELECT * FROM get_plan_targetlist_origins(
    'SELECT a, b FROM part_origin WHERE a = 999'
);

SELECT * FROM get_plan_targetlist_origins(
    'SELECT FROM tab_origin WHERE 1=0'
);

SELECT * FROM get_plan_targetlist_origins(
    'SELECT a, generate_series(1, 2) AS g FROM tab_origin WHERE 1=0'
);

SELECT * FROM get_plan_targetlist_origins(
    'SELECT a, row_number() OVER () AS rn FROM tab_origin WHERE 1=0 GROUP BY a'
);

SELECT * FROM get_plan_targetlist_origins(
    'SELECT a FROM tab_origin UNION ALL SELECT a FROM tab_origin_other'
);

SELECT * FROM get_plan_targetlist_origins(
    'SELECT ctid, tableoid, a FROM tab_origin WHERE 1=0'
);

SELECT * FROM get_plan_targetlist_origins(
    'SELECT * FROM tab_origin_dropped WHERE 1=0'
);

RESET optimizer;
RESET search_path;
DROP SCHEMA test_targetlist_origins CASCADE;
DROP EXTENSION test_planner;
