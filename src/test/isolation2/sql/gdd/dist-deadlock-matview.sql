-- A write to the base table of a materialized view waits on the coordinator for
-- a REFRESH that has not committed yet. If that transaction then waits for the
-- write on a segment, the global deadlock detector must break the deadlock.

CREATE TABLE gdd_mv_base (a int, b int) DISTRIBUTED BY (a);
INSERT INTO gdd_mv_base SELECT i, i FROM generate_series(1, 10) i;
CREATE MATERIALIZED VIEW gdd_mv AS SELECT a, b FROM gdd_mv_base DISTRIBUTED BY (a);
-- The view must be expired already, so that the UPDATE keeps the status
UPDATE gdd_mv_base SET b = 0 WHERE a = 2;

-- Fail instead of waiting forever
10: SET lock_timeout = '60s';
20: SET lock_timeout = '60s';

10: BEGIN;
10: REFRESH MATERIALIZED VIEW gdd_mv;
20: BEGIN;

-- coordinator: con20 ==> con10, xid lock
20&: UPDATE gdd_mv_base SET b = 20 WHERE a = 1;
-- wait until con20 has locked the row on the segment
SELECT barrier();

-- segment: con10 ==> con20, xid lock
10>: UPDATE gdd_mv_base SET b = 10 WHERE a = 1;

-- con20 will be cancelled by gdd
20<:
20: ROLLBACK;
20q:

-- no more deadlock
10<:
10: COMMIT;
10q:

SELECT datastatus FROM gp_matview_aux WHERE mvname = 'gdd_mv';
SELECT b FROM gdd_mv_base WHERE a = 1;
DROP MATERIALIZED VIEW gdd_mv;
DROP TABLE gdd_mv_base;
