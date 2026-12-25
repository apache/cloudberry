# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed
# with this work for additional information regarding copyright
# ownership. The ASF licenses this file to You under the Apache
# License, Version 2.0 (the "License"); you may not use this file
# except in compliance with the License. You may obtain a copy of the
# License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
# implied. See the License for the specific language governing
# permissions and limitations under the License.

# Test the vacuum_interrupt_count counter of pg_stat_vacuum.
#
# vacuum_interrupt_count records how many times a vacuum in the database was
# interrupted by an error.  Suspend a vacuum with its error handler installed,
# wait for it to reach the fault, then cancel it with pg_cancel_backend().

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('main');
$node->init;
$node->append_conf(
	'postgresql.conf', qq[
autovacuum = off
]);
$node->start;

SKIP:
{
	skip 'vacuum cancellation requires fault injection', 3
	  unless check_pg_config('#define FAULT_INJECTOR 1');

	$node->safe_psql(
		'postgres', qq[
CREATE EXTENSION gp_inject_fault;
CREATE TABLE vacstat_int (id int) WITH (autovacuum_enabled = off);
INSERT INTO vacstat_int SELECT generate_series(1, 1000);
DELETE FROM vacstat_int;
SELECT gp_inject_fault('vacuum_rel_before_table_vacuum', 'suspend',
                      '', '', 'vacstat_int', 1, 1, 0, $node->{_dbid});
	]);

	# Start the vacuum in the background.  The \echo lets query_until()
	# return as soon as the VACUUM has been launched.
	my $appname = 'vacuum_interrupt_test';
	my $vac = $node->background_psql('postgres', on_error_stop => 0);
	$vac->query_until(
		qr/start/, qq[
SET application_name = '$appname';
\\echo start
VACUUM vacstat_int;
	]);

	# The fault stays suspended until cancellation.  Observing an active query or
	# a cost-delay wait would leave a race in which VACUUM could finish first.
	$node->safe_psql(
		'postgres', qq[
SELECT gp_wait_until_triggered_fault('vacuum_rel_before_table_vacuum',
                                     1, $node->{_dbid});
	]);

	my $cancelled = $node->safe_psql(
		'postgres', qq[
SELECT pg_cancel_backend(pid) FROM pg_stat_activity
 WHERE application_name = '$appname' AND query LIKE 'VACUUM%']);
	is($cancelled, 't', 'canceled the running vacuum');

	$vac->quit;
	like($vac->{stderr}, qr/canceling statement due to user request/,
		'vacuum canceled by user request');

	$node->safe_psql('postgres', qq[
SELECT gp_inject_fault('vacuum_rel_before_table_vacuum', 'reset', $node->{_dbid});
	]);

	is( $node->safe_psql(
			'postgres', qq[
SELECT vacuum_interrupt_count = 1 FROM pg_stat_vacuum WHERE datname = current_database()]),
		't',
		'cancellation increments vacuum_interrupt_count exactly once');
}

# AO compaction evaluates expression indexes.  Exceptions caught inside an
# index function must not count as interrupted vacuums, while escaping ones
# must count exactly once.
$node->safe_psql('postgres', q{
CREATE FUNCTION vacstat_index_value(i int) RETURNS int
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF current_setting('application_name') = 'vacuum_unhandled_error' THEN
        RAISE EXCEPTION 'unhandled index error';
    END IF;
    BEGIN
        RAISE EXCEPTION 'handled index error';
    EXCEPTION WHEN raise_exception THEN
        IF current_setting('application_name') = 'vacuum_handled_error' THEN
            RAISE NOTICE 'caught index error during compaction';
        END IF;
        RETURN i;
    END;
END;
$$;
});

for my $orientation ('row', 'column')
{
    my $table = "vacstat_caught_$orientation";
    $node->safe_psql('postgres', qq{
CREATE TABLE $table (id int) WITH (appendonly=true, orientation=$orientation);
CREATE INDEX ${table}_idx ON $table (vacstat_index_value(id));
INSERT INTO $table SELECT generate_series(1, 100);
DELETE FROM $table WHERE id % 2 = 0;
});
    my $before = $node->safe_psql('postgres', q{
SELECT vacuum_interrupt_count FROM pg_stat_vacuum WHERE datname = current_database()
});
    my ($stdout, $stderr);
    is($node->psql('postgres', qq{
SET application_name = 'vacuum_handled_error';
SET gp_appendonly_compaction_threshold = 1;
VACUUM $table;
}, stdout => \$stdout, stderr => \$stderr), 0,
       "$orientation vacuum succeeds with caught index exceptions");
    like($stderr, qr/caught index error during compaction/,
         "$orientation compaction evaluated the exception-handling index function");
    is($node->safe_psql('postgres', q{
SELECT vacuum_interrupt_count FROM pg_stat_vacuum WHERE datname = current_database()
}), $before, "$orientation caught exceptions do not increment interruptions");
    is($node->safe_psql('postgres', "SELECT count(*) FROM $table"), '50',
       "$orientation vacuum preserves surviving rows");

    $node->safe_psql('postgres', "DELETE FROM $table WHERE id <= 25");
    isnt($node->psql('postgres', qq{
SET application_name = 'vacuum_unhandled_error';
SET gp_appendonly_compaction_threshold = 1;
VACUUM $table;
}, stdout => \$stdout, stderr => \$stderr), 0,
         "$orientation vacuum fails on an escaping index exception");
    like($stderr, qr/unhandled index error/,
         "$orientation reports the escaping index exception");
    is($node->safe_psql('postgres', q{
SELECT vacuum_interrupt_count FROM pg_stat_vacuum WHERE datname = current_database()
}), $before + 1, "$orientation escaping exception counts exactly once");
    $node->safe_psql('postgres', "DROP TABLE $table");
}
$node->safe_psql('postgres', 'DROP FUNCTION vacstat_index_value(int)');

$node->stop;

done_testing();
