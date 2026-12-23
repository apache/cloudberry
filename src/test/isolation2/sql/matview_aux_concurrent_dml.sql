-- All transactions that write to the base tables of a materialized view update
-- the status of the view in gp_matview_aux. Check that they wait for each
-- other, do not fail with "tuple concurrently updated", and leave the right
-- status: u = up to date, i = expired, only INSERTs, e = expired.

CREATE EXTENSION IF NOT EXISTS gp_inject_fault;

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

-- The same with an INSERT into a view that is already expired. The INSERT does
-- not change the status then, but the view still lacks the row.
1: INSERT INTO mvaux_t1 VALUES (20, 20);
1: BEGIN;
1: INSERT INTO mvaux_t1 VALUES (21, 21);
2: SET lock_timeout = '10s';
2: REFRESH MATERIALIZED VIEW mvaux_v;
2: RESET lock_timeout;
1: COMMIT;
1: SELECT * FROM mvaux_status WHERE mvname = 'mvaux_v';
1: SELECT * FROM mvaux_v WHERE a > 13 ORDER BY 1;
1: REFRESH MATERIALIZED VIEW mvaux_v;
1: SELECT * FROM mvaux_status WHERE mvname = 'mvaux_v';
1: SELECT * FROM mvaux_v WHERE a > 13 ORDER BY 1;

-- An INSERT that starts and commits while REFRESH runs its query. It must not
-- wait for REFRESH, and REFRESH must not miss it.
1: INSERT INTO mvaux_t1 VALUES (22, 22);
1: SELECT gp_inject_fault('matview_refresh_after_query', 'suspend', dbid) FROM gp_segment_configuration WHERE content = -1 AND role = 'p';
2&: REFRESH MATERIALIZED VIEW mvaux_v;
1: SELECT gp_wait_until_triggered_fault('matview_refresh_after_query', 1, dbid) FROM gp_segment_configuration WHERE content = -1 AND role = 'p';
1: SET lock_timeout = '10s';
1: INSERT INTO mvaux_t1 VALUES (23, 23);
1: RESET lock_timeout;
1: SELECT gp_inject_fault('matview_refresh_after_query', 'reset', dbid) FROM gp_segment_configuration WHERE content = -1 AND role = 'p';
2<:
1: SELECT * FROM mvaux_status WHERE mvname = 'mvaux_v';
1: SELECT * FROM mvaux_v WHERE a > 21 ORDER BY 1;
1: REFRESH MATERIALIZED VIEW mvaux_v;
1: SELECT * FROM mvaux_status WHERE mvname = 'mvaux_v';
1: SELECT * FROM mvaux_v WHERE a > 21 ORDER BY 1;

-- An INSERT after REFRESH, but before its commit, has to wait
1: INSERT INTO mvaux_t1 VALUES (24, 24);
1: BEGIN;
1: REFRESH MATERIALIZED VIEW mvaux_v;
2&: INSERT INTO mvaux_t1 VALUES (25, 25);
1: COMMIT;
2<:
1: SELECT * FROM mvaux_status WHERE mvname = 'mvaux_v';

-- The same if REFRESH is in a savepoint, after an UPDATE that has changed the
-- status too. The UPDATE is on the other base table, or else the INSERT would
-- wait for the table lock.
1: REFRESH MATERIALIZED VIEW mvaux_join;
1: INSERT INTO mvaux_t1 VALUES (31, 31);
1: BEGIN;
1: UPDATE mvaux_t2 SET b = b WHERE a = 2;
1: SAVEPOINT s;
1: REFRESH MATERIALIZED VIEW mvaux_join;
2&: INSERT INTO mvaux_t1 VALUES (30, 30);
1: RELEASE SAVEPOINT s;
1: COMMIT;
2<:
1: SELECT * FROM mvaux_status WHERE mvname = 'mvaux_join';
1: DELETE FROM mvaux_t1 WHERE a IN (30, 31);

-- REFRESH in REPEATABLE READ does not see an INSERT that has committed after
-- the snapshot was taken
1: BEGIN ISOLATION LEVEL REPEATABLE READ;
1: SELECT count(*) FROM mvaux_t1;
2: INSERT INTO mvaux_t1 VALUES (26, 26);
1: REFRESH MATERIALIZED VIEW mvaux_v;
1: COMMIT;
1: SELECT * FROM mvaux_status WHERE mvname = 'mvaux_v';
1: SELECT * FROM mvaux_v WHERE a > 23 ORDER BY 1;
1: REFRESH MATERIALIZED VIEW mvaux_v;
1: SELECT * FROM mvaux_status WHERE mvname = 'mvaux_v';
1: SELECT * FROM mvaux_v WHERE a > 23 ORDER BY 1;

-- The same if the view is up to date. REFRESH with the old snapshot removes the
-- new row from it, so it must become expired.
1: BEGIN ISOLATION LEVEL REPEATABLE READ;
1: SELECT count(*) FROM mvaux_t1;
2: INSERT INTO mvaux_t1 VALUES (27, 27);
2: REFRESH MATERIALIZED VIEW mvaux_v;
1: SET LOCAL gp_enable_refresh_fast_path = off;
1: REFRESH MATERIALIZED VIEW mvaux_v;
1: COMMIT;
1: SELECT * FROM mvaux_status WHERE mvname = 'mvaux_v';
1: SELECT * FROM mvaux_v WHERE a > 23 ORDER BY 1;
1: REFRESH MATERIALIZED VIEW mvaux_v;
1: SELECT * FROM mvaux_v WHERE a > 23 ORDER BY 1;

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

-- DROP does not wait for a write that does not change the status
1: CREATE MATERIALIZED VIEW mvaux_v3 AS SELECT a FROM mvaux_t1 DISTRIBUTED BY (a);
1: INSERT INTO mvaux_t1 VALUES (28, 28);
1: BEGIN;
1: INSERT INTO mvaux_t1 VALUES (29, 29);
2: SET lock_timeout = '10s';
2: DROP MATERIALIZED VIEW mvaux_v3;
2: RESET lock_timeout;
1: COMMIT;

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
