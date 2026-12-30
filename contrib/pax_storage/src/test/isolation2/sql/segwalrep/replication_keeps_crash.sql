-- Tests mark mirror down if replication walsender walreceiver keep
-- crash continuously.
--
-- Primary and mirror both alive, but wal replication crash happens
-- before start streaming data. And walsender, walreceiver keeps
-- re-connect continuously, this may block other processes.
-- GPDB will track the continuously failures for the replication.
-- If the failure times exceed a limitation, FTS will mark the mirror down
-- to avoid blocking other queries.
-- More details please refer to FTSGetReplicationDisconnectTime.

-- modify fts gucs to speed up the test.
-- start_ignore
-- Cloudberry: external FTS does not have this GUC.
1: alter system set gp_fts_probe_interval to 10;
-- end_ignore
1: alter system set gp_fts_replication_attempt_count to 3;
-- Cloudberry: the grace period also starts when the primary does, and an
-- earlier test may have just restarted it. Keep it above the 5 seconds between
-- two attempts, so that only the attempt count can mark the mirror down.
1: alter system set gp_fts_mark_mirror_down_grace_period to 10;
-- Cloudberry: the primary uses these two, so reload the segments too.
1: select gp_segment_id, pg_reload_conf() from gp_id union select gp_segment_id, pg_reload_conf() from gp_dist_random('gp_id');

SELECT role, preferred_role, content, status FROM gp_segment_configuration;

-- Error out before walsender streaming data
select gp_inject_fault_infinite('wal_sender_loop', 'error', dbid)
       from gp_segment_configuration where content=0 and role='p';

-- Should block in commit (SyncrepWaitForLSN()), waiting for commit
-- LSN to be flushed on mirror.
1&: create table mirror_block_t1 (a int) distributed by (a);

select gp_wait_until_triggered_fault('wal_sender_loop', 1, dbid) from gp_segment_configuration where role='p' and content=0;

-- trigger fts to mark mirror down.
select gp_request_fts_probe_scan();
!\retcode gpfts -A -D;

-- After gp_fts_replication_attempt_count attempts mirror will be marked down, and syncrep will
-- be marked off and hence the commit should get unblocked.
-- Without gp_fts_replication_attempt_count mirror will continuously connect and re-connect and
-- be in grace period to not be marked down.
1<:

-- expect: to see the content 0, mirror is mark down
select content, preferred_role, role, status, mode
from gp_segment_configuration
where content = 0;

select gp_inject_fault('wal_sender_loop', 'reset', dbid)
       from gp_segment_configuration where content=0 and role='p';

-- -- now, let's recover the mirror
!\retcode gprecoverseg -a  --no-progress;

-- loop while segments come in sync
select wait_until_all_segments_synchronized();

SELECT role, preferred_role, content, status FROM gp_segment_configuration;

drop table mirror_block_t1;

-- start_ignore
1: alter system reset gp_fts_probe_interval;
-- end_ignore
1: alter system reset gp_fts_replication_attempt_count;
1: alter system reset gp_fts_mark_mirror_down_grace_period;
1: select gp_segment_id, pg_reload_conf() from gp_id union select gp_segment_id, pg_reload_conf() from gp_dist_random('gp_id');
