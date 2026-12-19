\getenv abs_srcdir PG_ABS_SRCDIR
\set regress_dll :abs_srcdir '/regress.so'
create or replace function test_consume_xids(int4) returns void
as :'regress_dll', 'test_consume_xids'
language C;

set debug_burn_xids=on;

-- Speed up test.
ALTER SYSTEM SET autovacuum_naptime = 5;
select * from pg_reload_conf();

-- Autovacuum should take care of anti-XID wraparounds of catalog tables.
-- Because of that, the age of pg_class should not go much above
-- autovacuum_freeze_max_age (we assume the default of 200 million here).
SELECT age(relfrozenxid) < 200 * 1000000 FROM pg_class WHERE relname='pg_class';

-- Suspend the autovacuum worker from vacuuming before
-- ShmemVariableCache->latestCompletedXid is expected to be updated
SELECT gp_inject_fault('auto_vac_worker_before_do_autovacuum', 'suspend', '', 'regression', '', 1, -1, 0, 1);

-- track that we've updated the row in pg_database for oldest database
SELECT gp_inject_fault('vacuum_update_dat_frozen_xid', 'skip', '', 'regression', '', 1, -1, 0, 1);

-- A worker launched before the suspend fault was injected has already passed
-- it, and could freeze pg_class while we consume xids below. Wait for such
-- workers to finish; workers held by the fault have not reported any activity.
DO $$
BEGIN
     FOR i in 1..1500 loop
	      IF NOT EXISTS (SELECT 1 FROM pg_stat_activity
	                     WHERE backend_type = 'autovacuum worker'
	                       AND datname = 'regression' AND query <> '') THEN
	         RETURN;
	      END IF;
	      PERFORM pg_sleep(0.2);
	      PERFORM pg_stat_clear_snapshot();
     END LOOP;
     raise notice 'autovacuum worker is still running';
END$$;

select test_consume_xids(100 * 1000000);
select test_consume_xids(100 * 1000000);
select test_consume_xids(10 * 1000000);

SELECT age(relfrozenxid) < 200 * 1000000 FROM pg_class WHERE relname='pg_class';

-- Wait until autovacuum is triggered
SELECT gp_wait_until_triggered_fault('auto_vac_worker_before_do_autovacuum', 1, 1);
SELECT gp_inject_fault('auto_vac_worker_before_do_autovacuum', 'reset', 1);

-- wait until autovacuum worker updates pg_database
SELECT gp_wait_until_triggered_fault('vacuum_update_dat_frozen_xid', 1, 1);
SELECT gp_inject_fault('vacuum_update_dat_frozen_xid', 'reset', 1);

-- catalog table should be young
-- We only wait for 1 worker above to update the datfrozenxid. Based
-- on age of database multiple workers can be invoked to perform the
-- job. Given that number is not deterministic, we need to have retry
-- logic to check for age dropped for the database or not.
DO $$
DECLARE young BOOLEAN;
BEGIN
     FOR i in 1..1500 loop
	      SELECT age(relfrozenxid) < 200 * 1000000
	      FROM pg_class WHERE relname='pg_class'
	      into young;

	      IF young THEN
	         raise notice 'Regression Database is young now';
		 EXIT;
	      END IF;
	      PERFORM pg_sleep(0.2);
     END LOOP;

     IF not young THEN
	raise notice 'Regression Database is still old';
     END IF;
END$$;

-- Verify AO storage reloptions are not copied as zeroed AutoVacOpts
-- (which would cause repeated aggressive TOAST wraparound vacuums,
-- override log_autovacuum_min_duration = -1, and disable auto-analyze
-- on AO tables with storage reloptions).
SELECT gp_inject_fault('auto_vac_worker_before_do_autovacuum', 'suspend', '', 'regression', '', 1, -1, 0, 1);

DO $$
BEGIN
     FOR i in 1..1500 loop
	      IF NOT EXISTS (SELECT 1 FROM pg_stat_activity
	                     WHERE backend_type = 'autovacuum worker'
	                       AND datname = current_database() AND query <> '') THEN
	         RETURN;
	      END IF;
	      PERFORM pg_sleep(0.2);
	      PERFORM pg_stat_clear_snapshot();
     END LOOP;
     raise notice 'autovacuum worker is still running';
END$$;

ALTER SYSTEM SET autovacuum_naptime = 1;
ALTER SYSTEM SET log_autovacuum_min_duration = -1;
select * from pg_reload_conf();

CREATE SCHEMA ao_av_relopts_test;
CREATE TABLE ao_av_relopts_test.ao_row_storage_opts (id int, payload text)
    WITH (appendonly=true, orientation=row, compresstype=zlib, compresslevel=1, checksum=true)
    DISTRIBUTED RANDOMLY;
CREATE TABLE ao_av_relopts_test.ao_row_explicit_toast (id int, payload text)
    WITH (appendonly=true, orientation=row, compresstype=zlib, compresslevel=1, checksum=true,
          toast.autovacuum_freeze_max_age=100000)
    DISTRIBUTED RANDOMLY;
CREATE TABLE ao_av_relopts_test.ao_col_storage_opts (id int, payload text)
    WITH (appendonly=true, orientation=column, compresstype=zlib, compresslevel=1, checksum=true)
    DISTRIBUTED RANDOMLY;

SET gp_autostats_mode = 'none';
INSERT INTO ao_av_relopts_test.ao_col_storage_opts
    SELECT i, repeat('x', 10) FROM generate_series(1, 200) i;
RESET gp_autostats_mode;
SELECT gp_stat_force_next_flush();

SELECT test_consume_xids(150000);
-- Advance latestCompletedXid so OldestXmin reflects the consumed XIDs.
SELECT txid_current() IS NOT NULL AS xid_advanced;

SELECT gp_wait_until_triggered_fault('auto_vac_worker_before_do_autovacuum', 1, 1);

-- Restore autovacuum_naptime before releasing the worker so the launcher does
-- not spawn another worker 1s later while this cycle is still running.
ALTER SYSTEM RESET autovacuum_naptime;
select * from pg_reload_conf();
SELECT gp_inject_fault('auto_vac_worker_before_do_autovacuum', 'reset', 1);

DO $$
BEGIN
     FOR i in 1..1500 loop
	      PERFORM pg_stat_clear_snapshot();
	      IF NOT EXISTS (SELECT 1 FROM pg_stat_activity
	                     WHERE backend_type = 'autovacuum worker'
	                       AND datname = current_database()) THEN
	         RETURN;
	      END IF;
	      PERFORM pg_sleep(0.1);
     END LOOP;
     raise notice 'autovacuum worker did not finish';
END$$;

SELECT pg_stat_clear_snapshot();

SELECT c.relname,
       t.reloptions IS NULL AS toast_no_opts,
       age(t.relfrozenxid) >= 150000 AS toast_age_ge_150k,
       age(t.relfrozenxid) < 100000 AS toast_age_lt_100k,
       s.autovacuum_count > 0 AS toast_autovacuumed,
       ps.autoanalyze_count > 0 AS parent_autoanalyzed
FROM pg_class c
LEFT JOIN pg_class t ON t.oid = c.reltoastrelid
LEFT JOIN pg_stat_all_tables s ON s.relid = t.oid
LEFT JOIN pg_stat_all_tables ps ON ps.relid = c.oid
WHERE c.relnamespace = 'ao_av_relopts_test'::regnamespace
ORDER BY c.relname;

SELECT count(*) AS unexpected_autovac_logs
FROM gp_toolkit.__gp_log_master_ext
WHERE logmessage LIKE 'automatic %'
  AND (logmessage LIKE '%.ao_av_relopts_test.%'
       OR EXISTS (SELECT 1
                  FROM pg_class c
                  JOIN pg_class t ON t.oid = c.reltoastrelid
                  WHERE c.relnamespace = 'ao_av_relopts_test'::regnamespace
                    AND logmessage LIKE '%.' || t.relname || '"%'));

DROP TABLE ao_av_relopts_test.ao_row_storage_opts,
           ao_av_relopts_test.ao_row_explicit_toast,
           ao_av_relopts_test.ao_col_storage_opts;
DROP SCHEMA ao_av_relopts_test;

-- Reset GUCs.
ALTER SYSTEM RESET log_autovacuum_min_duration;
select * from pg_reload_conf();
