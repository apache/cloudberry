-- Temp tables use shared buffers in Cloudberry (RelationUsesLocalBuffers()
-- is always false) and their files are named with TempRelBackendId.  A
-- process that flushes a buffer without knowing its relation (bgwriter, or a
-- backend evicting a victim buffer) picks the file from the buffer's BM_TEMP
-- flag, so a temp table page read back into shared buffers must carry
-- BM_TEMP as well.  Otherwise flushing it opens "base/<db>/<relfilenode>",
-- fails with "could not open file", and the page stays dirty for good: every
-- backend that later tries to evict it fails the same way.
--
-- VACUUM FULL writes the new relfilenode directly, not through shared
-- buffers, so the UPDATE below has to read the temp table's pages back in.

CREATE EXTENSION IF NOT EXISTS gp_inject_fault;
CREATE EXTENSION IF NOT EXISTS pg_buffercache;

CREATE OR REPLACE FUNCTION temp_dirty_buffers(rel regclass) RETURNS SETOF bigint AS $$
  SELECT count(*) FROM pg_buffercache b JOIN pg_class c ON b.relfilenode = c.relfilenode
   WHERE c.oid = rel AND b.isdirty
     AND b.reldatabase = (SELECT oid FROM pg_database WHERE datname = current_database())
$$ LANGUAGE sql EXECUTE ON ALL SEGMENTS;

CREATE OR REPLACE FUNCTION wait_temp_flushed(rel regclass, timeout int) RETURNS boolean AS $$
DECLARE
  d bigint; /* in func */
BEGIN
  FOR i IN 0..timeout LOOP
    SELECT sum(n) INTO d FROM temp_dirty_buffers(rel) n; /* in func */
    IF d = 0 THEN
      RETURN true; /* in func */
    END IF; /* in func */
    PERFORM pg_sleep(0.5); /* in func */
  END LOOP; /* in func */
  RETURN false; /* in func */
END; /* in func */
$$ LANGUAGE plpgsql;

CREATE TEMP TABLE temp_bgw(a int, b text) DISTRIBUTED BY (a);
INSERT INTO temp_bgw SELECT i, 'x' FROM generate_series(1, 100) i;
VACUUM FULL temp_bgw;

-- Keep bgwriter from writing anything until the pages are dirty.
SELECT gp_inject_fault_infinite('fault_in_background_writer_main', 'suspend', dbid)
  FROM gp_segment_configuration WHERE role = 'p' AND content > -1;
SELECT gp_wait_until_triggered_fault('fault_in_background_writer_main', 1, dbid)
  FROM gp_segment_configuration WHERE role = 'p' AND content > -1;

-- Read the temp table's pages back into shared buffers and dirty them.
UPDATE temp_bgw SET b = 'y';
SELECT sum(n) > 0 AS dirtied FROM temp_dirty_buffers('temp_bgw') n;

-- Let bgwriter write out every dirty buffer; the temp table's must succeed.
SELECT gp_inject_fault_infinite('bg_buffer_sync_default_logic', 'skip', dbid)
  FROM gp_segment_configuration WHERE role = 'p' AND content > -1;
SELECT gp_inject_fault('fault_in_background_writer_main', 'resume', dbid)
  FROM gp_segment_configuration WHERE role = 'p' AND content > -1;
SELECT wait_temp_flushed('temp_bgw', 40) AS flushed;

SELECT count(*) FROM temp_bgw WHERE b = 'y';

SELECT gp_inject_fault('bg_buffer_sync_default_logic', 'reset', dbid)
  FROM gp_segment_configuration WHERE role = 'p' AND content > -1;
SELECT gp_inject_fault('fault_in_background_writer_main', 'reset', dbid)
  FROM gp_segment_configuration WHERE role = 'p' AND content > -1;
DROP TABLE temp_bgw;
DROP FUNCTION wait_temp_flushed(regclass, int);
DROP FUNCTION temp_dirty_buffers(regclass);
DROP EXTENSION pg_buffercache;
