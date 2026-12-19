-- start_ignore
CREATE SCHEMA qp_orca_fallback;
SET search_path to qp_orca_fallback;
-- end_ignore

-- Test the optimizer_enable_dml_constraints GUC, which forces GPORCA to fall back when there
-- are NULL or CHECK constraints on a table.

set optimizer_trace_fallback = on;

DROP TABLE IF EXISTS constr_tab;
CREATE TABLE constr_tab ( a int check (a>0) , b int, c int, d int, CHECK (a+b>5)) DISTRIBUTED BY (a);

set optimizer_enable_dml_constraints = off;
explain insert into constr_tab values (1,2,3);

set optimizer_enable_dml_constraints=on;
explain insert into constr_tab values (1,2,3);

-- The remaining tests require a row in the table.
INSERT INTO constr_tab VALUES(1,5,3,4);

set optimizer_enable_dml_constraints=off;

explain update constr_tab set a = 10;
explain update constr_tab set b = 10;

set optimizer_enable_dml_constraints=on;
explain update constr_tab set b = 10;

-- Same, with NOT NULL constraint.
DROP TABLE IF EXISTS constr_tab;
CREATE TABLE constr_tab ( a int NOT NULL, b int, c int, d int, CHECK (a+b>5)) DISTRIBUTED BY (a);
INSERT INTO constr_tab VALUES(1,5,3,4);

set optimizer_enable_dml_constraints=off;
explain update constr_tab set a = 10;

DROP TABLE IF EXISTS constr_tab;
CREATE TABLE constr_tab ( a int NOT NULL, b int NOT NULL, c int NOT NULL, d int NOT NULL) DISTRIBUTED BY (a,b);
INSERT INTO constr_tab VALUES(1,5,3,4);
INSERT INTO constr_tab VALUES(1,5,3,4);

set optimizer_enable_dml_constraints=off;
explain update constr_tab set b = 10;

DROP TABLE IF EXISTS constr_tab;
CREATE TABLE constr_tab ( a int, b int, c int, d int) DISTRIBUTED BY (a);
INSERT INTO constr_tab VALUES(1,5,3,4);
INSERT INTO constr_tab VALUES(1,5,3,4);

set optimizer_enable_dml_constraints=off;
explain update constr_tab set a = 10;

-- Test ORCA fallback on "FROM ONLY"

CREATE TABLE homer (a int, b int, c int)
DISTRIBUTED BY (a)
PARTITION BY range(b)
    SUBPARTITION BY range(c)
        SUBPARTITION TEMPLATE (
            START(40) END(46) EVERY(3)
        )
(START(0) END(4) EVERY(2));

INSERT INTO homer VALUES (1,0,40),(2,1,43),(3,2,41),(4,3,44);

SELECT * FROM ONLY homer;

SELECT * FROM ONLY homer_1_prt_1;

UPDATE ONLY homer SET c = c + 1;
SELECT * FROM homer;

DELETE FROM ONLY homer WHERE a = 3;
SELECT * FROM homer;

-- ORCA should not fallback just because external tables are in FROM clause
-- start_ignore
CREATE TABLE heap_t1 (a int, b int) DISTRIBUTED BY (b);
CREATE EXTERNAL TABLE ext_table_no_fallback (a int, b int) LOCATION ('gpfdist://myhost:8080/test.csv') FORMAT 'CSV';
-- end_ignore
EXPLAIN SELECT * FROM ext_table_no_fallback;
EXPLAIN SELECT * FROM ONLY ext_table_no_fallback;
EXPLAIN INSERT INTO heap_t1 SELECT * FROM ONLY ext_table_no_fallback;

set optimizer_enable_dml=off;
EXPLAIN INSERT INTO homer VALUES (1,0,40),(2,1,43),(3,2,41),(4,3,44);
EXPLAIN UPDATE ONLY homer SET c = c + 1;
EXPLAIN DELETE FROM ONLY homer WHERE a = 3;
set optimizer_enable_dml=on;

create table foo(a int, b int);
insert into foo select i%100, i%100 from generate_series(1,10000)i;
analyze foo;
set optimizer_enable_hashagg = on;
set optimizer_enable_groupagg = on;
explain select count(*) from foo group by a;
set optimizer_enable_hashagg = off;
set optimizer_enable_groupagg = on;
explain select count(*) from foo group by a;
set optimizer_enable_hashagg = off;
set optimizer_enable_groupagg = off;
explain select count(*) from foo group by a;

-- Orca should fallback for RTE_TABLEFUNC RTE type
explain SELECT * FROM xmltable('/root' passing '' COLUMNS element text);

create table ext_part(a int) partition by list(a);
create table p1(a int);
create external web table p2_ext (like p1) EXECUTE 'cat something.txt' FORMAT 'TEXT';
alter table ext_part attach partition p1 for values in (1);
alter table ext_part attach partition p2_ext for values in (2);
explain insert into ext_part values (1);
explain delete from ext_part where a=1;
explain update ext_part set a=1;
set optimizer_enable_orderedagg=off;
select array_agg(a order by b)
  from (values (1,4),(2,3),(3,1),(4,2)) v(a,b);

-- Orca should fallback if a function in 'from' clause uses 'WITH ORDINALITY'
SELECT * FROM jsonb_array_elements('["b", "a"]'::jsonb) WITH ORDINALITY;

-- The walker that detects a CTE Consumer on a different slice than its
-- replicated Producer. Without it ORCA would emit a plan with cross-slice
-- replicated CTE Consumers that hangs at execution.
-- start_ignore
DROP TABLE IF EXISTS tbl1, tbl2;
-- end_ignore
CREATE TABLE tbl2 (id numeric, refrcode varchar(255), referenceid numeric)
DISTRIBUTED REPLICATED;
CREATE TABLE tbl1 (id bigserial, iscalctrg varchar(15) NOT NULL,
                   iscalcdetail varchar(15))
DISTRIBUTED REPLICATED;
-- start_ignore
INSERT INTO tbl2 SELECT i, 'A'||(i%5), 101991
  FROM generate_series(1, 50000) i;
INSERT INTO tbl1 (iscalctrg, iscalcdetail)
  SELECT 'A'||(i%5), 'A'||(i%7) FROM generate_series(1, 50000) i;
ANALYZE tbl1;
ANALYZE tbl2;
-- end_ignore

-- Case 1: walker triggers fallback. With scalar subqueries on the CTE
-- ORCA produces a plan whose CTE Producer is replicated and Consumers
-- live on a different slice -- the walker raises ExmiExpr2DXLUnsupported
-- and trace_fallback DETAIL says "CTE Consumer placed on a different
-- slice than its replicated Producer".
EXPLAIN (COSTS OFF)
WITH t2 AS (SELECT id, refrcode FROM tbl2 WHERE referenceid = 101991)
SELECT p.iscalctrg,
       (SELECT refrcode FROM t2 WHERE refrcode = p.iscalctrg    LIMIT 1) AS r,
       (SELECT refrcode FROM t2 WHERE refrcode = p.iscalcdetail LIMIT 1) AS r1
FROM tbl1 p
LIMIT 1;

-- Case 2: walker correctly stays silent. The same CTE referenced from a
-- JOIN: ORCA pins the Producer body to a single segment with a One-Time
-- Filter (gp_execution_segment() = N), so the Producer's child
-- distribution is EdtSingleton, not replicated -- the walker skips it.
EXPLAIN (COSTS OFF)
WITH t1 AS (SELECT * FROM tbl1),
     t2 AS (SELECT id, refrcode FROM tbl2 WHERE referenceid = 101991)
SELECT p.* FROM t1 p
  JOIN t2 r  ON p.iscalctrg   = r.refrcode
  JOIN t2 r1 ON p.iscalcdetail = r1.refrcode
LIMIT 1;

DROP TABLE tbl1, tbl2;

-- GPORCA must fall back to the Postgres-based planner for foreign tables
-- with foreign segments (ADD FOREIGN SEGMENT), including after metadata
-- caching and when used as a partition.
RESET optimizer_enable_hashagg;
RESET optimizer_enable_groupagg;
-- start_ignore
CREATE EXTENSION IF NOT EXISTS postgres_fdw;
DO $d$
BEGIN
    EXECUTE $$CREATE SERVER fs_srv1 FOREIGN DATA WRAPPER postgres_fdw
        OPTIONS (dbname '$$||current_database()||$$',
                 port '$$||current_setting('port')||$$')$$;
    EXECUTE $$CREATE SERVER fs_srv2 FOREIGN DATA WRAPPER postgres_fdw
        OPTIONS (dbname '$$||current_database()||$$',
                 port '$$||current_setting('port')||$$')$$;
END;
$d$;
CREATE USER MAPPING FOR CURRENT_USER SERVER fs_srv1;
CREATE USER MAPPING FOR CURRENT_USER SERVER fs_srv2;
-- end_ignore

CREATE TABLE fs_remote (a int, b text) DISTRIBUTED BY (a);
INSERT INTO fs_remote VALUES (1, 'r1'), (2, 'r2');

CREATE FOREIGN TABLE fs_tbl1 (a int, b text) SERVER fs_srv1
    OPTIONS (schema_name 'qp_orca_fallback', table_name 'fs_remote', mpp_execute 'all segments');

-- Control case without foreign segments stays on GPORCA and populates MDCache.
EXPLAIN (COSTS OFF) SELECT * FROM fs_tbl1;

ADD FOREIGN SEGMENT FROM SERVER fs_srv1 INTO fs_tbl1;
ADD FOREIGN SEGMENT FROM SERVER fs_srv2 INTO fs_tbl1;

EXPLAIN (COSTS OFF) SELECT * FROM fs_tbl1;
SELECT b, count(*) FROM fs_tbl1 GROUP BY b ORDER BY b;
SELECT count(*), sum(cnt)
FROM (SELECT gp_foreign_server, b, count(*) AS cnt FROM fs_tbl1 GROUP BY 1, 2 OFFSET 0) t
WHERE gp_foreign_server <> 0;

CREATE FOREIGN TABLE fs_tbl2 (a int, b text) SERVER fs_srv1
    OPTIONS (schema_name 'qp_orca_fallback', table_name 'fs_remote', mpp_execute 'all segments');
ADD FOREIGN SEGMENT FROM SERVER fs_srv1 INTO fs_tbl2;
ADD FOREIGN SEGMENT FROM SERVER fs_srv2 INTO fs_tbl2;

EXPLAIN (COSTS OFF)
SELECT count(*) FROM fs_tbl1 a JOIN fs_tbl2 b
    ON a.a = b.a AND a.gp_foreign_server = b.gp_foreign_server;
SELECT count(*) FROM fs_tbl1 a JOIN fs_tbl2 b
    ON a.a = b.a AND a.gp_foreign_server = b.gp_foreign_server;

CREATE TABLE fs_part (a int, b text) DISTRIBUTED BY (a) PARTITION BY RANGE (a);
CREATE TABLE fs_part_h PARTITION OF fs_part FOR VALUES FROM (1) TO (10);
INSERT INTO fs_part_h VALUES (1, 'h1');
CREATE FOREIGN TABLE fs_part_f PARTITION OF fs_part FOR VALUES FROM (10) TO (20)
    SERVER fs_srv1
    OPTIONS (schema_name 'qp_orca_fallback', table_name 'fs_remote', mpp_execute 'all segments');
ANALYZE fs_part;

EXPLAIN (COSTS OFF) SELECT * FROM fs_part;

ADD FOREIGN SEGMENT FROM SERVER fs_srv1 INTO fs_part_f;
ADD FOREIGN SEGMENT FROM SERVER fs_srv2 INTO fs_part_f;

EXPLAIN (COSTS OFF) SELECT * FROM fs_part;

DROP TABLE fs_part, fs_remote;
DROP FOREIGN TABLE fs_tbl1, fs_tbl2;
DROP USER MAPPING FOR CURRENT_USER SERVER fs_srv1;
DROP USER MAPPING FOR CURRENT_USER SERVER fs_srv2;
DROP SERVER fs_srv1, fs_srv2;

-- start_ignore
-- FIXME: gpcheckcat fails due to mismatching distribution policy if this table isn't dropped
-- Keep this table around once this is fixed
reset optimizer_enable_orderedagg;
drop table ext_part;
-- end_ignore
