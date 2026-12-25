CREATE TABLE vacstat_test (a int);
INSERT INTO vacstat_test SELECT i FROM generate_series(1,10) i ;
VACUUM vacstat_test;

-- Confirm that VACUUM has updated stats from all nodes
SELECT true FROM pg_class WHERE oid='vacstat_test'::regclass
AND relpages > 0
AND reltuples > 0
AND relallvisible > 0;

SELECT true FROM pg_class WHERE oid='vacstat_test'::regclass
AND relpages =
    (SELECT SUM(relpages) FROM gp_dist_random('pg_class')
     WHERE oid='vacstat_test'::regclass)
AND reltuples =
    (SELECT SUM(reltuples) FROM gp_dist_random('pg_class')
     WHERE oid='vacstat_test'::regclass)
AND relallvisible =
    (SELECT SUM(relallvisible) FROM gp_dist_random('pg_class')
     WHERE oid='vacstat_test'::regclass);

DROP TABLE vacstat_test;

-- Core GUC regression: reconnect with timing enabled at session startup.
-- Segment processes must keep the default off across coordinator startup
-- options, SET, and ROLLBACK.  All three checks expect t.
\connect -reuse-previous=on "options='-c track_cost_delay_timing=on'"
SELECT bool_and(setting = 'off') AS segment_timing_local
  FROM gp_dist_random('pg_settings') WHERE name = 'track_cost_delay_timing';
BEGIN;
SET track_cost_delay_timing = off;
SELECT bool_and(setting = 'off') AS segment_timing_local
  FROM gp_dist_random('pg_settings') WHERE name = 'track_cost_delay_timing';
ROLLBACK;
SELECT bool_and(setting = 'off') AS segment_timing_local
  FROM gp_dist_random('pg_settings') WHERE name = 'track_cost_delay_timing';
RESET track_cost_delay_timing;

-- Core index-summary regression: two indexes on the same table must give
-- exactly two summary rows.  Joining by table OID alone used to multiply
-- rows and mix index timings; compare each index with its own segment sum.
CREATE TABLE core_summary_test (a int, b int) DISTRIBUTED BY (a);
CREATE INDEX core_summary_a ON core_summary_test(a);
CREATE INDEX core_summary_b ON core_summary_test(b);
INSERT INTO core_summary_test SELECT g, g FROM generate_series(1, 10000) g;
DELETE FROM core_summary_test WHERE a % 2 = 0;
CREATE TABLE core_timing_repl (a int) DISTRIBUTED REPLICATED;
INSERT INTO core_timing_repl SELECT generate_series(1, 1000);
DELETE FROM core_timing_repl;
VACUUM core_summary_test, core_timing_repl;
SELECT count(*) AS summary_indexes,
       count(DISTINCT indexrelid) AS distinct_indexes
  FROM gp_stat_all_indexes_summary WHERE relname = 'core_summary_test';
SELECT bool_and(s.total_vacuum_time = d.total_vacuum_time) AS index_totals_match
  FROM gp_stat_all_indexes_summary s
  JOIN (SELECT indexrelid, sum(total_vacuum_time) AS total_vacuum_time
          FROM gp_dist_random('pg_stat_all_indexes')
         WHERE relname = 'core_summary_test' GROUP BY indexrelid) d
    USING (indexrelid)
 WHERE s.relname = 'core_summary_test';
-- Native timing summaries work without a statistics extension.
SELECT count(*) = 2 AND bool_and(total_vacuum_time > 0) AS tables_vacuum_timed
  FROM gp_stat_all_tables_summary
 WHERE relname IN ('core_summary_test', 'core_timing_repl');
-- Flush database timing before checking its cluster aggregate.
SELECT gp_stat_force_next_flush();
SELECT total_vacuum_time > 0 AS database_vacuum_timed
  FROM gp_stat_vacuum_summary
 WHERE datname = current_database();
DROP TABLE core_summary_test, core_timing_repl;
--
-- BUFFER_USAGE_LIMIT must be dispatched to the segments, including 0, which
-- means not to use a ring buffer.  I/O done through the ring buffer is counted
-- in context 'vacuum'.  Auto-analyze on the segments is counted there too, so
-- this has to run with autovacuum disabled.
--
CREATE TABLE vac_buffer_limit (a int, b text) USING heap
  WITH (autovacuum_enabled = false) DISTRIBUTED BY (a);
INSERT INTO vac_buffer_limit SELECT i, repeat('x', 200) FROM generate_series(1, 10000) i;
CREATE VIEW vac_ring_io AS
  SELECT coalesce(sum(reads + hits), 0) AS cnt FROM gp_stat_io
  WHERE gp_segment_id >= 0 AND backend_type = 'client backend'
    AND object = 'relation' AND context = 'vacuum';
SELECT gp_stat_force_next_flush();
SELECT cnt AS ring_io_0 FROM vac_ring_io \gset
DELETE FROM vac_buffer_limit WHERE a % 4 = 0;
VACUUM (BUFFER_USAGE_LIMIT 0) vac_buffer_limit;
SELECT gp_stat_force_next_flush();
SELECT cnt AS ring_io_1 FROM vac_ring_io \gset
DELETE FROM vac_buffer_limit WHERE a % 4 = 1;
VACUUM (BUFFER_USAGE_LIMIT '128 kB') vac_buffer_limit;
SELECT gp_stat_force_next_flush();
SELECT cnt AS ring_io_2 FROM vac_ring_io \gset
SELECT :ring_io_1 - :ring_io_0 AS ring_io_with_limit_0,
       :ring_io_2 > :ring_io_1 AS ring_used_with_limit_128kb;
-- allowed with FULL if ANALYZE is given too
VACUUM (FULL, ANALYZE, BUFFER_USAGE_LIMIT 0) vac_buffer_limit;
VACUUM (FULL, ANALYZE, BUFFER_USAGE_LIMIT '512 kB') vac_buffer_limit;
DROP VIEW vac_ring_io;
DROP TABLE vac_buffer_limit;
