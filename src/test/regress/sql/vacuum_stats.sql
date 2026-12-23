-- Database-wide statistics resets must not affect other regression tests.
\set vacuum_stats_original_db :DBNAME
CREATE DATABASE vacuum_stats_test;
\connect vacuum_stats_test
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

-- Native work counters and cluster summaries need no statistics extension.
CREATE TABLE work_stats_dist (a int PRIMARY KEY) DISTRIBUTED BY (a);
CREATE TABLE work_stats_repl (a int) DISTRIBUTED REPLICATED;
INSERT INTO work_stats_dist SELECT generate_series(1, 2000);
ANALYZE work_stats_dist;
INSERT INTO work_stats_repl SELECT generate_series(1, 2000);
ANALYZE work_stats_repl;
VACUUM (FREEZE) work_stats_dist, work_stats_repl;
SELECT relname, freeze_age_vacuum_count =
       CASE WHEN relname = 'work_stats_repl' THEN 1
            ELSE (SELECT numsegments FROM gp_distribution_policy
                  WHERE localoid = 'work_stats_dist'::regclass) END AS freeze_count_matches,
       tuples_frozen = 2000 AS freeze_work_recorded
  FROM gp_stat_vacuum_tables_summary
 WHERE relname IN ('work_stats_dist', 'work_stats_repl') ORDER BY relname;
SELECT count(*) = 2 * (SELECT numsegments FROM gp_distribution_policy
                      WHERE localoid = 'work_stats_dist'::regclass)
       AND bool_and(freeze_age_vacuum_count = 1) AS per_segment_counts
  FROM gp_stat_vacuum_tables
 WHERE relname IN ('work_stats_dist', 'work_stats_repl') AND gp_segment_id >= 0;
SELECT count(*) = 2 AND bool_and(freeze_age_vacuum_count = 0)
         AS no_coordinator_freeze_count
  FROM pg_stat_vacuum_tables
 WHERE relname IN ('work_stats_dist', 'work_stats_repl');
DELETE FROM work_stats_dist WHERE a <= 100;
DELETE FROM work_stats_repl WHERE a <= 100;
VACUUM work_stats_dist, work_stats_repl;
SELECT relname, tuples_deleted = 100 AS deleted_matches
  FROM gp_stat_vacuum_tables_summary
 WHERE relname IN ('work_stats_dist', 'work_stats_repl') ORDER BY relname;
SELECT tuples_deleted = 100 AS index_work_matches
  FROM gp_stat_vacuum_indexes_summary WHERE indexrelname = 'work_stats_dist_pkey';
-- Native work-only resets preserve other counters and relation scope.
-- Flush DML counters before taking the reset baseline. Publication is async.
SELECT gp_stat_force_next_flush();
DO $$
DECLARE
    attempt integer;
BEGIN
    FOR attempt IN 1..600 LOOP
        PERFORM pg_stat_clear_snapshot();
        PERFORM pg_stat_clear_snapshot() FROM gp_dist_random('gp_id');
        IF (SELECT count(*) = 2 AND bool_and(ins = 2000 AND del = 100)
              FROM (SELECT sum(n_tup_ins) AS ins, sum(n_tup_del) AS del
                      FROM gp_stat_all_tables WHERE relname = 'work_stats_dist'
                      GROUP BY (gp_segment_id = -1)) totals) THEN
            RETURN;
        END IF;
        PERFORM pg_sleep(0.1);
    END LOOP;
    RAISE EXCEPTION 'DML statistics did not become visible before reset';
END
$$;
CREATE TEMP TABLE work_other_before AS
  SELECT gp_segment_id AS instance_id, relid, n_tup_ins, n_tup_del, vacuum_count, analyze_count,
         total_vacuum_time
    FROM gp_stat_all_tables WHERE relname = 'work_stats_dist'
  DISTRIBUTED BY (relid);
SELECT gp_stat_reset_vacuum_stats('work_stats_dist'::regclass);
SELECT count(*) = (SELECT count(*) FROM gp_segment_configuration WHERE role = 'p')
       AND bool_and(tuples_deleted = 0 AND pages_scanned = 0
                    AND tuples_frozen = 0 AND freeze_age_vacuum_count = 0)
         AS work_reset_on_all_instances
  FROM gp_stat_vacuum_tables WHERE relname = 'work_stats_dist';
SELECT tuples_deleted = 100 AS other_relation_preserved
  FROM gp_stat_vacuum_tables_summary WHERE relname = 'work_stats_repl';
SELECT tuples_deleted = 100 AS index_preserved
  FROM gp_stat_vacuum_indexes_summary WHERE indexrelname = 'work_stats_dist_pkey';
SELECT bool_and(s.relid IS NOT NULL AND b.relid IS NOT NULL
                AND s.n_tup_ins = b.n_tup_ins AND s.n_tup_del = b.n_tup_del
                AND s.vacuum_count = b.vacuum_count
                AND s.analyze_count = b.analyze_count
                AND s.total_vacuum_time = b.total_vacuum_time) AS other_counters_preserved
  FROM (SELECT gp_segment_id AS instance_id, relid,
               n_tup_ins, n_tup_del, vacuum_count, analyze_count, total_vacuum_time
          FROM gp_stat_all_tables WHERE relname = 'work_stats_dist') s
  FULL JOIN work_other_before b USING (instance_id, relid);
DROP TABLE work_other_before;
DROP TABLE work_stats_dist, work_stats_repl;

CREATE TABLE work_stats_ao (a int) WITH (appendonly = true) DISTRIBUTED BY (a);
CREATE TABLE work_stats_aoco (a int) WITH (appendonly = true, orientation = column) DISTRIBUTED BY (a);
INSERT INTO work_stats_ao SELECT generate_series(1, 2000);
ANALYZE work_stats_ao;
INSERT INTO work_stats_aoco SELECT generate_series(1, 2000);
ANALYZE work_stats_aoco;
DELETE FROM work_stats_ao WHERE a <= 1000;
DELETE FROM work_stats_aoco WHERE a <= 1000;
VACUUM work_stats_ao, work_stats_aoco;
SELECT relname, tuples_deleted = 1000 AND tuples_moved = 1000
       AND compacted_segments > 0 AND pages_scanned > 0 AS compaction_matches
  FROM gp_stat_vacuum_tables_summary
 WHERE relname IN ('work_stats_ao', 'work_stats_aoco') ORDER BY relname;
-- The database form clears AO work and aggregates on all instances.
SELECT gp_stat_force_next_flush();
SELECT gp_stat_reset_vacuum_stats();
SELECT bool_and(tuples_deleted = 0 AND tuples_moved = 0
                AND compacted_segments = 0 AND pages_scanned = 0
                AND total_file_segs = 0) AS ao_work_reset
  FROM gp_stat_vacuum_tables
 WHERE relname IN ('work_stats_ao', 'work_stats_aoco');
SELECT bool_and(tuples_deleted = 0 AND pages_scanned = 0
                AND tuples_frozen = 0 AND compacted_segments = 0) AS database_work_reset
  FROM gp_stat_vacuum WHERE datname = current_database();
DROP TABLE work_stats_ao, work_stats_aoco;

-- TOAST relations inherit the replicated owner's normalization policy.
CREATE TABLE work_stats_toast (a int, payload text) DISTRIBUTED REPLICATED;
ALTER TABLE work_stats_toast ALTER COLUMN payload SET STORAGE EXTERNAL;
INSERT INTO work_stats_toast SELECT g, repeat(md5(g::text), 2048)
  FROM generate_series(1, 100) g;
DELETE FROM work_stats_toast WHERE a <= 50;
VACUUM work_stats_toast;
SELECT count(*) = 1 AND bool_and(s.tuples_deleted > 0 AND
       s.tuples_deleted = raw.total / d.numsegments) AS toast_work_normalized
  FROM gp_stat_vacuum_tables_summary s
  JOIN pg_class owner ON owner.reltoastrelid = s.relid
  JOIN gp_distribution_policy d ON d.localoid = owner.oid
  JOIN (SELECT relid, sum(tuples_deleted) AS total
          FROM gp_dist_random('pg_stat_vacuum_tables') GROUP BY relid) raw
    ON raw.relid = s.relid
 WHERE owner.oid = 'work_stats_toast'::regclass;
SELECT count(*) = 1 AND bool_and(s.tuples_deleted > 0 AND
       s.tuples_deleted = raw.total / d.numsegments) AS toast_index_normalized
  FROM gp_stat_vacuum_indexes_summary s
  JOIN pg_index i ON i.indexrelid = s.indexrelid
  JOIN pg_class owner ON owner.reltoastrelid = i.indrelid
  JOIN gp_distribution_policy d ON d.localoid = owner.oid
  JOIN (SELECT indexrelid, sum(tuples_deleted) AS total
          FROM gp_dist_random('pg_stat_vacuum_indexes') GROUP BY indexrelid) raw
    ON raw.indexrelid = s.indexrelid
 WHERE owner.oid = 'work_stats_toast'::regclass;
DROP TABLE work_stats_toast;

-- Replicated AO auxiliary tables and their indexes use the parent's policy.
CREATE TABLE work_stats_ao_repl (a int)
  WITH (appendonly = true) DISTRIBUTED REPLICATED;
CREATE TABLE work_stats_aoco_repl (a int)
  WITH (appendonly = true, orientation = column) DISTRIBUTED REPLICATED;
CREATE INDEX work_stats_ao_repl_idx ON work_stats_ao_repl (a);
CREATE INDEX work_stats_aoco_repl_idx ON work_stats_aoco_repl (a);
INSERT INTO work_stats_ao_repl SELECT generate_series(1, 2000);
INSERT INTO work_stats_aoco_repl SELECT generate_series(1, 2000);
DELETE FROM work_stats_ao_repl WHERE a <= 1000;
DELETE FROM work_stats_aoco_repl WHERE a <= 1000;
VACUUM work_stats_ao_repl, work_stats_aoco_repl;
VACUUM work_stats_ao_repl, work_stats_aoco_repl;
SELECT a.columnstore, count(*) = 3 AND sum(s.pages_scanned) > 0 AND
       bool_and(s.pages_scanned = (raw.total / d.numsegments)::bigint)
         AS auxiliary_work_normalized
  FROM pg_appendonly a
  JOIN gp_distribution_policy d ON d.localoid = a.relid
  JOIN gp_stat_vacuum_tables_summary s
    ON s.relid IN (a.segrelid, a.blkdirrelid, a.visimaprelid)
  JOIN (SELECT relid, sum(pages_scanned) AS total
          FROM gp_dist_random('pg_stat_vacuum_tables') GROUP BY relid) raw
    ON raw.relid = s.relid
 WHERE a.relid IN ('work_stats_ao_repl'::regclass,
                   'work_stats_aoco_repl'::regclass)
 GROUP BY a.columnstore ORDER BY a.columnstore;
SELECT a.columnstore, count(*) >= 2 AND sum(s.tuples_deleted) > 0 AND
       bool_and(s.tuples_deleted = (raw.total / d.numsegments)::bigint)
         AS auxiliary_index_work_normalized
  FROM pg_appendonly a
  JOIN gp_distribution_policy d ON d.localoid = a.relid
  JOIN pg_index i ON i.indrelid IN (a.segrelid, a.blkdirrelid, a.visimaprelid)
  JOIN gp_stat_vacuum_indexes_summary s ON s.indexrelid = i.indexrelid
  JOIN (SELECT indexrelid, sum(tuples_deleted) AS total
          FROM gp_dist_random('pg_stat_vacuum_indexes') GROUP BY indexrelid) raw
    ON raw.indexrelid = s.indexrelid
 WHERE a.relid IN ('work_stats_ao_repl'::regclass,
                   'work_stats_aoco_repl'::regclass)
 GROUP BY a.columnstore ORDER BY a.columnstore;
DROP TABLE work_stats_ao_repl, work_stats_aoco_repl;

-- FREEZE must not count empty coordinator copies, including nested auxiliaries.
CREATE TABLE freeze_heap (a int, b text) DISTRIBUTED BY (a);
CREATE TABLE freeze_repl (a int, b text) DISTRIBUTED REPLICATED;
CREATE TABLE freeze_ao (a int, b text) WITH (appendonly=true) DISTRIBUTED BY (a);
CREATE TABLE freeze_aoco (a int, b text)
  WITH (appendonly=true, orientation=column) DISTRIBUTED REPLICATED;
CREATE INDEX freeze_ao_idx ON freeze_ao(a);
CREATE INDEX freeze_aoco_idx ON freeze_aoco(a);
SELECT gp_stat_reset_vacuum_stats();
VACUUM (FREEZE) freeze_heap, freeze_repl, freeze_ao, freeze_aoco;
SELECT count(*) > 0 AND bool_and(freeze_age_vacuum_count = 0) AS coordinator_freeze_zero
  FROM pg_stat_vacuum_tables WHERE relid >= 16384;
SELECT sum(freeze_age_vacuum_count) > 0 AS segment_freeze_counted
  FROM gp_dist_random('pg_stat_vacuum_tables');
DROP TABLE freeze_heap, freeze_repl, freeze_ao, freeze_aoco;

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

-- Drop the test database, including its database-level statistics.
\connect :vacuum_stats_original_db
DROP DATABASE vacuum_stats_test;
