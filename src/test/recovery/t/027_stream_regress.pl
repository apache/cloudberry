# Run the standard regression tests with streaming replication
use strict;
use warnings;
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use File::Basename;

# Initialize primary node
# Cloudberry: start the nodes as coordinators (content -1), the way a
# single-node instance runs; see below.
my $node_primary =
  PostgreSQL::Test::Cluster->new('primary', gp_contentid => -1);
$node_primary->init(allows_streaming => 1);

# Increase some settings that Cluster->new makes too low by default.
# Cloudberry: 50 rather than 25, since the singlenode_regress schedule used
# below has groups of up to 22 tests.
$node_primary->adjust_conf('postgresql.conf', 'max_connections', '50');
$node_primary->append_conf('postgresql.conf',
	'max_prepared_transactions = 10');

# Enable pg_stat_statements to force tests to do query jumbling.
# pg_stat_statements.max should be large enough to hold all the entries
# of the regression database.
$node_primary->append_conf(
	'postgresql.conf',
	qq{shared_preload_libraries = 'pg_stat_statements'
pg_stat_statements.max = 50000
compute_query_id = 'regress'
});

# We'll stick with Cluster->new's small default shared_buffers, but since that
# makes synchronized seqscans more probable, it risks changing the results of
# some test queries.  Disable synchronized seqscans to prevent that.
$node_primary->append_conf('postgresql.conf', 'synchronize_seqscans = off');
# Cloudberry: with 32kB blocks, Cluster->new's 1MB is only 32 buffers, too few
# for some index builds ("no unpinned buffers available"), and some plans in
# the singlenode_regress expected output need the larger size ic-singlenode
# runs with.
$node_primary->adjust_conf('postgresql.conf', 'shared_buffers', '128MB');

# Cloudberry: a TAP node is a single instance without segments, so the
# regress parallel_schedule, whose expected output assumes a full cluster,
# cannot run here.  Run the singlenode_regress parallel_schedule instead and
# put the node in single-node mode, the way ic-singlenode runs it.  The
# standby inherits these settings through the base backup.
$node_primary->append_conf(
	'postgresql.conf',
	qq{gp_internal_is_singlenode = on
gp_appendonly_insert_files = 0
});
# Cloudberry: log_line_prefix is defunct, so reading pg_file_settings in the
# sysviews test warns about the line Cluster->init writes.  Drop it.
{
	my $conffile = $node_primary->data_dir . '/postgresql.conf';
	my $conf = slurp_file($conffile);
	$conf =~ s/^log_line_prefix\b.*\n//mg;
	open my $fh, '>', $conffile or die "could not write \"$conffile\": $!";
	print $fh $conf;
	close $fh;
}

# WAL consistency checking is resource intensive so require opt-in with the
# PG_TEST_EXTRA environment variable.
if (   $ENV{PG_TEST_EXTRA}
	&& $ENV{PG_TEST_EXTRA} =~ m/\bwal_consistency_checking\b/)
{
	$node_primary->append_conf('postgresql.conf',
		'wal_consistency_checking = all');
}

$node_primary->start;
is( $node_primary->psql(
		'postgres',
		qq[SELECT pg_create_physical_replication_slot('standby_1');]),
	0,
	'physical slot created on primary');
my $backup_name = 'my_backup';

# Take backup
$node_primary->backup($backup_name);

# Create streaming standby linking to primary
my $node_standby_1 =
  PostgreSQL::Test::Cluster->new('standby_1', gp_contentid => -1);
$node_standby_1->init_from_backup($node_primary, $backup_name,
	has_streaming => 1);
$node_standby_1->append_conf('postgresql.conf',
	"primary_slot_name = standby_1");
$node_standby_1->append_conf('postgresql.conf',
	'max_standby_streaming_delay = 600s');
$node_standby_1->start;

my $dlpath = dirname($ENV{REGRESS_SHLIB});
my $outputdir = $PostgreSQL::Test::Utils::tmp_check;

# Cloudberry: pg_regress looks up the coordinator's hostname in
# gp_segment_configuration, which is empty on a TAP node.  Register the
# primary there, as gpinitsystem does.
$node_primary->safe_psql('postgres',
	"SELECT pg_catalog.gp_add_segment("
	  . $node_primary->dbid
	  . "::int2, -1::int2, 'p', 'p', 's', 'u', "
	  . $node_primary->port
	  . ", 'localhost', 'localhost', '"
	  . $node_primary->data_dir
	  . "')");

# Cloudberry: pg_regress does not create the tablespace directory; the
# singlenode_regress Makefile does that before running it.
mkdir "$outputdir/testtablespace";

# Run the regression tests against the primary.
my $extra_opts = $ENV{EXTRA_REGRESS_OPTS} || "";
# Cloudberry: pg_regress queries the server (gp_internal_is_singlenode and
# gp_segment_configuration) before it applies --host and --port, so point the
# environment at the primary as well.
local $ENV{PGHOST} = $node_primary->host;
local $ENV{PGPORT} = $node_primary->port;
my $rc =
  system($ENV{PG_REGRESS}
	  . " $extra_opts "
	  . "--dlpath=\"$dlpath\" "
	  . "--bindir= "
	  . "--host="
	  . $node_primary->host . " "
	  . "--port="
	  . $node_primary->port . " "
	  . "--schedule=../singlenode_regress/parallel_schedule "
	  . "--max-concurrent-tests=24 "
	  . "--inputdir=../singlenode_regress "
	  . "--init-file=../singlenode_regress/init_file "
	  . "--expecteddir=\"$outputdir\" "
	  . "--outputdir=\"$outputdir\"");
if ($rc != 0)
{
	# Dump out the regression diffs file, if there is one
	my $diffs = "$outputdir/regression.diffs";
	if (-e $diffs)
	{
		print "=== dumping $diffs ===\n";
		print slurp_file($diffs);
		print "=== EOF ===\n";
	}
}
is($rc, 0, 'regression tests pass');

# Clobber all sequences with their next value, so that we don't have
# differences between nodes due to caching.
$node_primary->psql('regression',
	"select setval(seqrelid, nextval(seqrelid)) from pg_sequence");

# Wait for standby to catch up
$node_primary->wait_for_replay_catchup($node_standby_1);

# Perform a logical dump of primary and standby, and check that they match
command_ok(
	[
		'pg_dumpall', '-f', $outputdir . '/primary.dump',
		'--restrict-key=test',
		'--no-sync', '-p', $node_primary->port,
		'--no-unlogged-table-data'    # if unlogged, standby has schema only
	],
	'dump primary server');
command_ok(
	[
		'pg_dumpall', '-f', $outputdir . '/standby.dump',
		'--restrict-key=test',
		'--no-sync', '-p', $node_standby_1->port
	],
	'dump standby server');
command_ok(
	[ 'diff', $outputdir . '/primary.dump', $outputdir . '/standby.dump' ],
	'compare primary and standby dumps');

# Likewise for the catalogs of the regression database, after disabling
# autovacuum to make fields like relpages stop changing.
$node_primary->append_conf('postgresql.conf', 'autovacuum = off');
$node_primary->restart;
$node_primary->wait_for_replay_catchup($node_standby_1);
command_ok(
	[
		'pg_dump',
		('--schema', 'pg_catalog'),
		('-f', $outputdir . '/catalogs_primary.dump'),
		'--no-sync',
		'--restrict-key=test',
		('-p', $node_primary->port),
		'--no-unlogged-table-data',
		'regression'
	],
	'dump catalogs of primary server');
command_ok(
	[
		'pg_dump',
		('--schema', 'pg_catalog'),
		('-f', $outputdir . '/catalogs_standby.dump'),
		'--no-sync',
		'--restrict-key=test',
		('-p', $node_standby_1->port),
		'regression'
	],
	'dump catalogs of standby server');
command_ok(
	[
		'diff',
		$outputdir . '/catalogs_primary.dump',
		$outputdir . '/catalogs_standby.dump'
	],
	'compare primary and standby catalog dumps');

SKIP:
{
	# Cloudberry: pg_stat_statements stores entries only on a coordinator in
	# dispatch mode, so it stays empty on this utility-mode node.  The
	# regression run above still jumbles every query (compute_query_id).
	skip "pg_stat_statements records nothing in utility mode", 1;

	# Check some data from pg_stat_statements.
	$node_primary->safe_psql('postgres', 'CREATE EXTENSION pg_stat_statements');
	# This gathers data based on the first characters for some common query types,
	# checking that reports are generated for SELECT, DMLs, and DDL queries with
	# CREATE.
	my $result = $node_primary->safe_psql(
		'postgres',
		qq{WITH select_stats AS
  (SELECT upper(substr(query, 1, 6)) AS select_query
     FROM pg_stat_statements
     WHERE upper(substr(query, 1, 6)) IN ('SELECT', 'UPDATE',
                                          'INSERT', 'DELETE',
                                          'CREATE'))
  SELECT select_query, count(select_query) > 1 AS some_rows
    FROM select_stats
    GROUP BY select_query ORDER BY select_query;});
	is( $result, qq(CREATE|t
DELETE|t
INSERT|t
SELECT|t
UPDATE|t), 'check contents of pg_stat_statements on regression database');
}

$node_standby_1->stop;
$node_primary->stop;

done_testing();
