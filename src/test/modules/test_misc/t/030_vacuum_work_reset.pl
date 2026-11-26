# Copyright (c) 2026, PostgreSQL Global Development Group

# VACUUM work has a native reset that does not clear other statistics.
use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('vacuum_work_reset');
$node->init;
$node->append_conf('postgresql.conf', 'autovacuum = off');
$node->start;
$node->safe_psql('postgres', 'CREATE DATABASE other_work');
for my $db ('postgres', 'other_work')
{
    $node->safe_psql($db, q{
CREATE TABLE reset_work (id int PRIMARY KEY);
INSERT INTO reset_work SELECT generate_series(1, 1000);
DELETE FROM reset_work WHERE id <= 100;
ANALYZE reset_work;
VACUUM (FREEZE) reset_work;
SELECT pg_stat_force_next_flush();
});
}
my $work_sql = q{
SELECT row_to_json(s) FROM pg_stat_get_vacuum_stats('reset_work'::regclass) s
};
my $db_work_sql = q{
SELECT row_to_json(s) FROM pg_stat_get_vacuum_database_stats(
 (SELECT oid FROM pg_database WHERE datname = current_database())) s
};
my $other_sql = q{
SELECT n_tup_ins, n_tup_del, n_mod_since_analyze, vacuum_count, analyze_count,
       last_vacuum, last_analyze, total_vacuum_time, total_autovacuum_time,
       total_analyze_time, total_autoanalyze_time, total_vacuum_delay_time,
       total_autovacuum_delay_time, vacuum_failsafe_count, pages_frozen,
       pages_all_visible
  FROM pg_stat_all_tables WHERE relname = 'reset_work'
};
my $zero_sql = q{
SELECT bool_and(value::bigint = 0)
  FROM pg_stat_get_vacuum_stats('reset_work'::regclass) s,
       LATERAL jsonb_each_text(to_jsonb(s))
};
my $before = $node->safe_psql('postgres', $work_sql);
my $other_db_before = $node->safe_psql('other_work', $work_sql);
my $db_before = $node->safe_psql('postgres', $db_work_sql);
my $other_before = $node->safe_psql('postgres', $other_sql);
my $reset_sql = q{
SELECT work_stats_reset FROM pg_stat_vacuum WHERE datname = current_database()
};
my $ordinary_reset_sql = q{
SELECT stats_reset FROM pg_stat_database WHERE datname = current_database()
};
my $reset_before = $node->safe_psql('postgres', $reset_sql);
my $ordinary_reset_before = $node->safe_psql('postgres', $ordinary_reset_sql);

$node->safe_psql('postgres', 'CREATE ROLE work_reader');
for my $call ('pg_stat_reset_vacuum_stats()',
              q[pg_stat_reset_vacuum_stats('reset_work'::regclass)],
              'gp_stat_reset_vacuum_stats()')
{
    my ($stdout, $stderr);
    my $ret = $node->psql('postgres', "SET ROLE work_reader; SELECT $call",
        stdout => \$stdout, stderr => \$stderr);
    isnt($ret, 0, "$call denied without reset privilege");
    like($stderr, qr/permission denied for function/, 'function ACL protects reset');
}
is($node->safe_psql('postgres', $work_sql), $before, 'denied reset preserves work');
$node->safe_psql('postgres', q{
SELECT pg_stat_reset_vacuum_stats(0);
SELECT pg_stat_reset_vacuum_stats(4294967294);
});
is($node->safe_psql('postgres', $work_sql), $before,
   'missing relation and OID zero do not reset the database');

$node->safe_psql('postgres', q{
GRANT EXECUTE ON FUNCTION pg_stat_reset_vacuum_stats(oid) TO work_reader;
SET ROLE work_reader;
SELECT pg_stat_reset_vacuum_stats('reset_work'::regclass);
});
is($node->safe_psql('postgres', $zero_sql), 't', 'relation reset clears every work field');
is($node->safe_psql('postgres', $other_sql), $other_before,
   'relation reset preserves timestamps, invocation counts and other statistics');
is($node->safe_psql('postgres', $db_work_sql), $db_before,
   'relation reset preserves database work aggregate');
is($node->safe_psql('postgres', $reset_sql), $reset_before,
   'relation reset preserves the database work reset timestamp');
is($node->safe_psql('postgres', q{
SELECT tuples_deleted FROM pg_stat_get_vacuum_stats('reset_work_pkey'::regclass)
}), '100', 'relation reset leaves index work untouched');
is($node->safe_psql('other_work', $work_sql), $other_db_before,
   'relation reset leaves other databases untouched');

$node->safe_psql('postgres', q{
SELECT pg_stat_reset_vacuum_stats('reset_work_pkey'::regclass);
VACUUM (DISABLE_PAGE_SKIPPING) reset_work;
VACUUM pg_shdepend;
SELECT pg_stat_force_next_flush();
});
is($node->safe_psql('postgres', q{
SELECT pages_scanned > 0 FROM pg_stat_get_vacuum_stats('reset_work'::regclass)
}), 't', 'work accumulation resumes after reset');
my $shared_sql = q{
SELECT row_to_json(s) FROM pg_stat_get_vacuum_stats('pg_shdepend'::regclass) s
};
my $shared_before = $node->safe_psql('postgres', $shared_sql);
$other_before = $node->safe_psql('postgres', $other_sql);
$node->safe_psql('postgres', 'SELECT pg_stat_reset_vacuum_stats()');
is($node->safe_psql('postgres', q{
SELECT work_stats_reset >= pg_postmaster_start_time()
  FROM pg_stat_vacuum WHERE datname = current_database()
}), 't', 'database work reset records its own timestamp');
is($node->safe_psql('postgres', $ordinary_reset_sql), $ordinary_reset_before,
   'work reset preserves the ordinary database reset timestamp');
is($node->safe_psql('postgres', $zero_sql), 't', 'database reset clears relation work');
is($node->safe_psql('postgres', q{
SELECT bool_and(value::bigint = 0)
  FROM pg_stat_get_vacuum_database_stats(
    (SELECT oid FROM pg_database WHERE datname = current_database())) s,
    LATERAL jsonb_each_text(to_jsonb(s))
}), 't', 'database reset clears every database work field');
is($node->safe_psql('postgres', $other_sql), $other_before,
   'database reset preserves other relation statistics');
is($node->safe_psql('postgres', $shared_sql), $shared_before,
   'database reset leaves shared catalogs untouched');
is($node->safe_psql('other_work', $work_sql), $other_db_before,
   'database reset leaves another database untouched');
$node->safe_psql('postgres',
    q[SELECT pg_stat_reset_vacuum_stats('pg_shdepend'::regclass)]);
is($node->safe_psql('other_work', q{
SELECT pages_scanned FROM pg_stat_get_vacuum_stats('pg_shdepend'::regclass)
}), '0', 'explicit shared-catalog reset is visible from another database');

# A database reset must not republish this backend's pre-reset work.
$node->safe_psql('postgres', q{
VACUUM (DISABLE_PAGE_SKIPPING) reset_work;
SELECT pg_stat_reset_vacuum_stats(NULL);
SELECT pg_stat_force_next_flush();
});
is($node->safe_psql('postgres', q{
SELECT pages_scanned FROM pg_stat_get_vacuum_database_stats(
 (SELECT oid FROM pg_database WHERE datname = current_database()))
}), '0', 'a later flush does not republish work from before the reset');
my $saved_reset = $node->safe_psql('postgres', $reset_sql);
$node->restart;
is($node->safe_psql('postgres', $reset_sql), $saved_reset,
   'work reset timestamp survives a clean restart');
is($node->safe_psql('postgres', $zero_sql), 't', 'work stays reset after a clean restart');

# Inspect and reset work while the vacuum backend is still inside compaction,
# before it can flush pending statistics or return to its command loop.
SKIP:
{
    skip 'phase publication requires fault injection', 6
      unless check_pg_config('#define FAULT_INJECTOR 1');
    $node->safe_psql('postgres', 'CREATE EXTENSION gp_inject_fault');
    for my $orientation ('row', 'column')
    {
        my $table = "phase_work_$orientation";
        $node->safe_psql('postgres', qq{
CREATE TABLE $table (id int) WITH (appendonly=true, orientation=$orientation);
INSERT INTO $table SELECT generate_series(1, 2000);
DELETE FROM $table WHERE id <= 1000;
SELECT pg_stat_reset_vacuum_stats();
SELECT gp_inject_fault('vacuum_ao_after_compact_stats', 'suspend', $node->{_dbid});
});
        my $vac = $node->background_psql('postgres');
        $vac->query_until(qr/phase_vacuum_started/, qq{
\\echo phase_vacuum_started
VACUUM $table;
});
        $node->safe_psql('postgres', qq{
SELECT gp_wait_until_triggered_fault('vacuum_ao_after_compact_stats', 1, $node->{_dbid});
});
        is($node->safe_psql('postgres', qq{
SELECT t.compacted_segments > 0 AND t.tuples_moved = 1000
       AND d.compacted_segments = t.compacted_segments
       AND d.tuples_moved = t.tuples_moved
FROM pg_stat_vacuum_tables t, pg_stat_vacuum d
WHERE t.relname = '$table' AND d.datname = current_database()
}), 't', "$orientation publishes table and database work before returning from compaction");
        $node->safe_psql('postgres', qq{
SELECT pg_stat_reset_vacuum_stats();
SELECT gp_inject_fault('vacuum_ao_after_compact_stats', 'reset', $node->{_dbid});
});
        $vac->query_safe('SELECT pg_stat_force_next_flush()');
        $vac->quit;
        is($node->safe_psql('postgres', qq{
SELECT compacted_segments = 0 AND tuples_moved = 0
FROM pg_stat_vacuum_tables WHERE relname = '$table'
}), 't', "$orientation post-cleanup does not republish reset table compaction work");
        is($node->safe_psql('postgres', q{
SELECT compacted_segments = 0 AND tuples_moved = 0
FROM pg_stat_vacuum WHERE datname = current_database()
}), 't', "$orientation old backend cannot flush database compaction work after reset");
    }
}
is($node->safe_psql('other_work', $work_sql), $other_db_before,
   'untouched database history survives restart');
$node->safe_psql('postgres', 'SELECT pg_stat_reset()');
is($node->safe_psql('postgres', q{
SELECT v.work_stats_reset = d.stats_reset
  FROM pg_stat_vacuum v JOIN pg_stat_database d USING (datid)
 WHERE v.datname = current_database()
}), 't', 'ordinary database reset updates both reset timestamps');
$node->stop;
done_testing();
