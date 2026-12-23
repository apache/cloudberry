-- All transactions that write to the base tables of a materialized view update
-- the status of the view in gp_matview_aux. Check that they wait for each
-- other, do not fail with "tuple concurrently updated", and leave the right
-- status: u = up to date, i = expired, only INSERTs, e = expired.

1: CREATE TABLE mvaux_t1(a int, b int) DISTRIBUTED BY (a);
1: CREATE TABLE mvaux_t2(a int, b int) DISTRIBUTED BY (a);
1: INSERT INTO mvaux_t1 SELECT i, i FROM generate_series(1, 5) i;
1: INSERT INTO mvaux_t2 SELECT i, i FROM generate_series(1, 5) i;
1: CREATE MATERIALIZED VIEW mvaux_v AS SELECT a, sum(b) AS b FROM mvaux_t1 GROUP BY a DISTRIBUTED BY (a);
1: CREATE UNIQUE INDEX ON mvaux_v(a);
1: CREATE MATERIALIZED VIEW mvaux_join AS SELECT mvaux_t1.a, mvaux_t2.b FROM mvaux_t1, mvaux_t2 WHERE mvaux_t1.a = mvaux_t2.a DISTRIBUTED BY (a);
1: CREATE VIEW mvaux_status AS SELECT mvname, datastatus FROM gp_matview_aux WHERE mvname LIKE 'mvaux_%';
1: SELECT * FROM mvaux_status ORDER BY 1;

-- INSERT waits for INSERT
1: BEGIN;
1: INSERT INTO mvaux_t1 VALUES (6, 6);
2&: INSERT INTO mvaux_t1 VALUES (7, 7);
1: COMMIT;
2<:
1: SELECT * FROM mvaux_status ORDER BY 1;

-- The first INSERT is rolled back, the second one must set the status
1: REFRESH MATERIALIZED VIEW mvaux_v;
1: REFRESH MATERIALIZED VIEW mvaux_join;
1: BEGIN;
1: INSERT INTO mvaux_t1 VALUES (8, 8);
2&: INSERT INTO mvaux_t1 VALUES (9, 9);
1: ROLLBACK;
2<:
1: SELECT * FROM mvaux_status ORDER BY 1;

-- The same in REPEATABLE READ
1: REFRESH MATERIALIZED VIEW mvaux_v;
1: REFRESH MATERIALIZED VIEW mvaux_join;
2: BEGIN ISOLATION LEVEL REPEATABLE READ;
2: SELECT count(*) FROM mvaux_t1;
1: BEGIN;
1: INSERT INTO mvaux_t1 VALUES (10, 10);
2&: INSERT INTO mvaux_t1 VALUES (11, 11);
1: COMMIT;
2<:
2: COMMIT;
1: SELECT * FROM mvaux_status ORDER BY 1;

-- UPDATE of another base table of the same view. It must set the status to e,
-- although the INSERT has already set it to i.
1: REFRESH MATERIALIZED VIEW mvaux_v;
1: REFRESH MATERIALIZED VIEW mvaux_join;
1: BEGIN;
1: INSERT INTO mvaux_t1 VALUES (12, 12);
2&: UPDATE mvaux_t2 SET b = b + 1 WHERE a = 1;
1: COMMIT;
2<:
1: SELECT * FROM mvaux_status ORDER BY 1;

-- UPDATE waits for REFRESH, and the view is expired afterwards
1: BEGIN;
1: REFRESH MATERIALIZED VIEW CONCURRENTLY mvaux_v;
2&: UPDATE mvaux_t1 SET b = 100 WHERE a = 1;
1: COMMIT;
2<:
1: SELECT * FROM mvaux_status WHERE mvname = 'mvaux_v';
1: SELECT * FROM mvaux_v WHERE a = 1;

-- REFRESH does not see the uncommitted UPDATE. It must not wait, and must not
-- mark the view as up to date, or else the next REFRESH would do nothing.
1: REFRESH MATERIALIZED VIEW mvaux_v;
1: INSERT INTO mvaux_t1 VALUES (13, 13);
1: SELECT * FROM mvaux_status WHERE mvname = 'mvaux_v';
1: BEGIN;
1: UPDATE mvaux_t1 SET b = 200 WHERE a = 1;
2: SET lock_timeout = '10s';
2: REFRESH MATERIALIZED VIEW mvaux_v;
2: RESET lock_timeout;
1: COMMIT;
1: SELECT * FROM mvaux_status WHERE mvname = 'mvaux_v';
1: SELECT * FROM mvaux_v WHERE a = 1;
1: REFRESH MATERIALIZED VIEW mvaux_v;
1: SELECT * FROM mvaux_status WHERE mvname = 'mvaux_v';
1: SELECT * FROM mvaux_v WHERE a = 1;

-- WITH NO DATA has to wait, and expires the view
1: BEGIN;
1: INSERT INTO mvaux_t1 VALUES (14, 14);
2&: REFRESH MATERIALIZED VIEW mvaux_v WITH NO DATA;
1: COMMIT;
2<:
1: SELECT * FROM mvaux_status WHERE mvname = 'mvaux_v';

-- RENAME and DROP wait for a write to the base table
1: REFRESH MATERIALIZED VIEW mvaux_v;
1: BEGIN;
1: INSERT INTO mvaux_t1 VALUES (15, 15);
2&: ALTER MATERIALIZED VIEW mvaux_v RENAME TO mvaux_v2;
1: COMMIT;
2<:
1: SELECT * FROM mvaux_status WHERE mvname LIKE 'mvaux_v%';
1: REFRESH MATERIALIZED VIEW mvaux_v2;
1: BEGIN;
1: INSERT INTO mvaux_t1 VALUES (16, 16);
2&: DROP MATERIALIZED VIEW mvaux_v2;
1: COMMIT;
2<:
1: SELECT * FROM mvaux_status ORDER BY 1;

-- A write to the base table waits for DROP
1: REFRESH MATERIALIZED VIEW mvaux_join;
1: BEGIN;
1: DROP MATERIALIZED VIEW mvaux_join;
2&: INSERT INTO mvaux_t1 VALUES (17, 17);
1: COMMIT;
2<:
1: SELECT * FROM mvaux_status ORDER BY 1;
1: SELECT count(*) FROM mvaux_t1;

1: DROP VIEW mvaux_status;
1: DROP TABLE mvaux_t1, mvaux_t2;
1q:
2q:
