
# Copyright (c) 2021-2023, PostgreSQL Global Development Group

use strict;
use warnings;

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(usleep);

# Extract the file name of a $format from the contents of
# current_logfiles.
sub fetch_file_name
{
	my $logfiles = shift;
	my $format = shift;
	my @lines = split(/\n/, $logfiles);
	my $filename = undef;
	foreach my $line (@lines)
	{
		if ($line =~ /$format (.*)$/gm)
		{
			$filename = $1;
		}
	}

	return $filename;
}

# Check for a pattern in the logs associated to one format.
sub check_log_pattern
{
	local $Test::Builder::Level = $Test::Builder::Level + 1;

	my $format = shift;
	my $logfiles = shift;
	my $pattern = shift;
	my $node = shift;
	my $lfname = fetch_file_name($logfiles, $format);

	my $max_attempts = 10 * $PostgreSQL::Test::Utils::timeout_default;

	my $logcontents;
	for (my $attempts = 0; $attempts < $max_attempts; $attempts++)
	{
		$logcontents = slurp_file($node->data_dir . '/' . $lfname);
		last if $logcontents =~ m/$pattern/;
		usleep(100_000);
	}

	like($logcontents, qr/$pattern/,
		"found expected log file content for $format");

	# While we're at it, test pg_current_logfile() function
	is( $node->safe_psql('postgres', "SELECT pg_current_logfile('$format')"),
		$lfname,
		"pg_current_logfile() gives correct answer with $format");
	return;
}

# Set up node with logging collector
#
# Cloudberry: the logging collector always writes the main log, in CSV
# format by default (gp_log_format), which current_logfiles reports as
# "stderr".  Of the other destinations only jsonlog is supported; csvlog is
# accepted but ignored, so there is no csvlog entry.
my $node = PostgreSQL::Test::Cluster->new('primary');
$node->init();
$node->append_conf(
	'postgresql.conf', qq(
logging_collector = on
log_destination = 'stderr, csvlog, jsonlog'
# these ensure stability of test results:
log_rotation_age = 0
lc_messages = 'C'
));

$node->start();

# Cloudberry: csvlog is ignored, and the postmaster says so at startup, before
# the logging collector takes over, so the message is in the pg_ctl log file.
like(
	slurp_file($node->logfile),
	qr/values other than "+stderr"+ and "+jsonlog"+ are ignored/,
	'ignored log_destination values are reported');

# Verify that log output gets to the file

$node->psql('postgres', 'SELECT 1/0');

# might need to retry if logging collector process is slow...
my $max_attempts = 10 * $PostgreSQL::Test::Utils::timeout_default;

my $current_logfiles;
for (my $attempts = 0; $attempts < $max_attempts; $attempts++)
{
	eval {
		$current_logfiles = slurp_file($node->data_dir . '/current_logfiles');
	};
	last unless $@;
	usleep(100_000);
}
die $@ if $@;

note "current_logfiles = $current_logfiles";

like(
	$current_logfiles,
	qr|^stderr log/gpdb-.*csv
jsonlog log/gpdb-.*json$|,
	'current_logfiles is sane');

check_log_pattern('stderr', $current_logfiles, 'division by zero', $node);
check_log_pattern('jsonlog', $current_logfiles, 'division by zero', $node);

# Cloudberry: the JSON copies must not end up in the main CSV log, which the
# gp_toolkit log views parse, and they carry the MPP fields of the CSV log.
my $main_log = slurp_file(
	$node->data_dir . '/' . fetch_file_name($current_logfiles, 'stderr'));
unlike($main_log, qr/^\{"timestamp"/m, 'no JSON lines in the main log');
my $json_log = slurp_file(
	$node->data_dir . '/' . fetch_file_name($current_logfiles, 'jsonlog'));
like(
	$json_log,
	qr/"message":"division by zero".*"gp_session_id":-?\d+,"gp_command_count":-?\d+,"gp_segment_id":-?\d+,"slice_id":-?\d+/,
	'JSON log has the Cloudberry fields');

# Sleep 2 seconds and ask for log rotation; this should result in
# output into a different log file name.
sleep(2);
$node->logrotate();

# pg_ctl logrotate doesn't wait for rotation request to be completed.
# Allow a bit of time for it to happen.
my $new_current_logfiles;
for (my $attempts = 0; $attempts < $max_attempts; $attempts++)
{
	$new_current_logfiles = slurp_file($node->data_dir . '/current_logfiles');
	last if $new_current_logfiles ne $current_logfiles;
	usleep(100_000);
}

note "now current_logfiles = $new_current_logfiles";

like(
	$new_current_logfiles,
	qr|^stderr log/gpdb-.*csv
jsonlog log/gpdb-.*json$|,
	'new current_logfiles is sane');

# Verify that log output gets to this file, too
$node->psql('postgres', 'fee fi fo fum');

check_log_pattern('stderr', $new_current_logfiles, 'syntax error', $node);
check_log_pattern('jsonlog', $new_current_logfiles, 'syntax error', $node);

# Cloudberry: each JSON record carries its own timestamp, in the usual
# format.  The two errors above are at least two seconds apart.
sub json_timestamp
{
	my ($file, $message) = @_;
	foreach my $line (split(/\n/, slurp_file($file)))
	{
		return $1
		  if $line =~ /"message":"$message/
		  && $line =~ /^\{"timestamp":"([^"]*)"/;
	}
	return undef;
}
my $ts1 = json_timestamp($node->data_dir . '/'
	  . fetch_file_name($current_logfiles, 'jsonlog'), 'division by zero');
my $ts2 = json_timestamp($node->data_dir . '/'
	  . fetch_file_name($new_current_logfiles, 'jsonlog'),
	'syntax error');
note "JSON timestamps: $ts1, $ts2";
like($ts1, qr/^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3} \S+$/,
	'JSON timestamp is well-formed');
isnt($ts1, $ts2, 'JSON records carry their own timestamps');

# Cloudberry: jsonlog can be turned off and on again with a reload.  The
# logging collector closes or opens the JSON file and rewrites
# current_logfiles.
sub wait_for_current_logfiles
{
	my ($node, $pattern) = @_;
	my $contents;
	for (my $attempts = 0; $attempts < $max_attempts; $attempts++)
	{
		$contents = slurp_file($node->data_dir . '/current_logfiles');
		last if $contents =~ $pattern;
		usleep(100_000);
	}
	return $contents;
}

$node->adjust_conf('postgresql.conf', 'log_destination', "'stderr'");
$node->reload();
$current_logfiles =
  wait_for_current_logfiles($node, qr|^stderr log/gpdb-.*csv$|);
note "after turning jsonlog off, current_logfiles = $current_logfiles";
like(
	$current_logfiles,
	qr|^stderr log/gpdb-.*csv$|,
	'current_logfiles has no jsonlog entry once jsonlog is off');
is($node->safe_psql('postgres', "SELECT pg_current_logfile('jsonlog')"),
	'', 'pg_current_logfile() gives no jsonlog file once jsonlog is off');

my $old_json_log = $node->data_dir . '/'
  . fetch_file_name($new_current_logfiles, 'jsonlog');
$node->psql('postgres', 'SELECT jsonlog_off_marker');
check_log_pattern('stderr', $current_logfiles, 'jsonlog_off_marker', $node);
unlike(slurp_file($old_json_log),
	qr/jsonlog_off_marker/, 'nothing is written to JSON once jsonlog is off');

$node->adjust_conf('postgresql.conf', 'log_destination',
	"'stderr, jsonlog'");
$node->reload();
$current_logfiles = wait_for_current_logfiles($node,
	qr|^stderr log/gpdb-.*csv\njsonlog log/gpdb-.*json$|);
note "after turning jsonlog on, current_logfiles = $current_logfiles";
like(
	$current_logfiles,
	qr|^stderr log/gpdb-.*csv
jsonlog log/gpdb-.*json$|,
	'current_logfiles has a jsonlog entry once jsonlog is on again');

$node->psql('postgres', 'SELECT jsonlog_on_marker');
check_log_pattern('jsonlog', $current_logfiles, 'jsonlog_on_marker', $node);

$node->stop();

done_testing();
