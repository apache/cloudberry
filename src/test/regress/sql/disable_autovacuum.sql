alter system set autovacuum = off;
select gp_segment_id, pg_reload_conf() from gp_id union select gp_segment_id, pg_reload_conf() from gp_dist_random('gp_id');
-- Cloudberry: tests after this one count on VACUUM removing all dead tuples.
-- So wait until autovacuum has stopped on every node, and until no other
-- session holds a snapshot there.  A segment that was close to wraparound can
-- start one more launcher after the reload above, which then stays until the
-- next reload, so reload again while there is a launcher.  It is not visible
-- while it starts, so only trust several checks in a row.
DO $$
DECLARE
    busy bigint;
    launchers bigint;
    quiet int := 0;
BEGIN
    FOR i IN 1..600 LOOP
        SELECT count(*),
               count(*) FILTER (WHERE backend_type = 'autovacuum launcher')
          INTO busy, launchers FROM (
            SELECT sess_id, backend_type, backend_xid, backend_xmin
              FROM pg_stat_activity
            UNION ALL
            SELECT sess_id, backend_type, backend_xid, backend_xmin
              FROM gp_dist_random('pg_stat_activity')) a
         WHERE backend_type LIKE 'autovacuum%'
            OR (sess_id <> current_setting('gp_session_id')::int
                AND (backend_xid IS NOT NULL OR backend_xmin IS NOT NULL));
        IF busy > 0 THEN
            quiet := 0;
        ELSIF quiet = 4 THEN
            RETURN;
        ELSE
            quiet := quiet + 1;
        END IF;
        IF launchers > 0 THEN
            PERFORM pg_reload_conf();
            PERFORM pg_reload_conf() FROM gp_dist_random('gp_id');
        END IF;
        PERFORM pg_sleep(0.1);
        PERFORM pg_stat_clear_snapshot();
        PERFORM pg_stat_clear_snapshot() FROM gp_dist_random('gp_id');
    END LOOP;
    RAISE EXCEPTION '% autovacuum processes or snapshots are left', busy;
END
$$;
