-- Test that FTS does not fail over a primary that is replaying WAL in crash
-- recovery after a restart.
--
-- Since PG15 a restarted segment that replays WAL refuses connections with
-- "the database system is not accepting connections" instead of "the
-- database system is starting up".  FTS must still see the in-recovery
-- message with the replay location, so it waits for recovery to finish
-- instead of promoting the mirror.

-- Fail over after a single failed retry, so that the test catches it if FTS
-- treats a recovering primary as down.
-- Cloudberry: with external FTS this GUC does not exist, and gpfts gets the
-- number of retries on its command line below.
-- start_ignore
alter system set gp_fts_probe_retries to 1;
-- end_ignore
-- If the GUC exists, it must be set.
SELECT count(*) FROM pg_settings s WHERE name = 'gp_fts_probe_retries' AND NOT EXISTS (SELECT FROM pg_file_settings f WHERE f.name = s.name AND f.setting = '1' AND f.applied);
SELECT pg_reload_conf();

CREATE TABLE fts_crash_recovery (a int, b text) DISTRIBUTED BY (a);
CHECKPOINT;

-- Generate WAL on every segment, so that crash recovery takes a while.
-- Nothing holds the recovery, so on a very fast machine it may finish before
-- the probes below.  The test then passes without checking anything.
INSERT INTO fts_crash_recovery SELECT i, repeat('x', 1000) FROM generate_series(1, 600000) i;

-- Stop periodic FTS probes, so that no probe sees content 0 while it is
-- fully down between the stop and the start.
SELECT gp_inject_fault_infinite('fts_probe', 'skip', dbid) FROM gp_segment_configuration WHERE role = 'p' AND content = -1;

-- Restart content 0 without a shutdown checkpoint.  With hot_standby off,
-- pg_ctl returns as soon as crash recovery starts.
SELECT pg_ctl(datadir, 'restart', 'immediate') FROM gp_segment_configuration WHERE role = 'p' AND content = 0;

SELECT gp_inject_fault('fts_probe', 'reset', dbid) FROM gp_segment_configuration WHERE role = 'p' AND content = -1;

-- Probe content 0 while it replays WAL.  It must stay the primary.
SELECT gp_request_fts_probe_scan();
SELECT gp_request_fts_probe_scan();
SELECT gp_request_fts_probe_scan();
!\retcode gpfts -R 1 -A -D;
SELECT role, preferred_role, status FROM gp_segment_configuration WHERE content = 0 ORDER BY role;

-- The restart broke this session's connections to content 0, so check the
-- data from a new session.  Its gang creation retries until recovery has
-- finished.  Allow it 120 seconds, the default 10 may not be enough on a
-- slow machine.
1: SET gp_gang_creation_retry_count = 120;
1: SET gp_gang_creation_retry_timer = 1000;
1: SELECT count(*) FROM fts_crash_recovery;

-- Wait for the mirror to catch up.
SELECT gp_request_fts_probe_scan();
SELECT wait_until_all_segments_synchronized();
SELECT role, preferred_role, mode, status FROM gp_segment_configuration WHERE content = 0 ORDER BY role;

1: DROP TABLE fts_crash_recovery;
1q:
-- start_ignore
alter system reset gp_fts_probe_retries;
-- end_ignore
SELECT pg_reload_conf();
