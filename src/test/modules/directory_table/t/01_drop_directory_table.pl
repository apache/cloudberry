
#--------------------------------------------------------------------------
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
# 01_drop_directory_table.pl
#  Test drop directory table.
#  This test can only run with Unix-domain sockets.
#
# DROP DIRECTORY TABLE needs ownership of the directory table.  With
# WITH CONTENT it also removes the table's files, and that must not need
# ownership of the tablespace that holds them.  A failed or rolled-back DROP
# leaves the table and its files alone.  A plain DROP keeps the files.
#
# The node is a single utility-mode instance, so everything here is local to
# it: the catalog rows and the directory that holds the table's files.
#
# IDENTIFICATION
#	  src/test/modules/directory_table/t/01_drop_directory_table.pl
#
#--------------------------------------------------------------------------

use strict;
use warnings;
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
if (!$use_unix_sockets)
{
	plan skip_all =>
	  "drop directory table tests cannot run without Unix-domain sockets";
}

# Delete pg_hba.conf from the given node, add a new entry to it
# and then execute a reload to refresh it.
sub reset_pg_hba
{
	my $node       = shift;
	my $hba_method = shift;

	unlink($node->data_dir . '/pg_hba.conf');
	$node->append_conf('pg_hba.conf', "local all all $hba_method");
	$node->reload;
	return;
}

# Initialize primary node. Force UTF-8 encoding, so that we can use non-ASCII
# characters in the passwords below.
my $node = PostgreSQL::Test::Cluster->new('primary');
my ($ret, $stdout, $stderr);
$node->init(extra => [ '--locale=C', '--encoding=UTF8' ]);
$node->append_conf('postgresql.conf', "log_connections = on\n");
$node->start;

# Create test directory table.
$node->safe_psql(
    'postgres',
    "CREATE DIRECTORY TABLE test_dir1;
CREATE DIRECTORY TABLE test_dir2;
");

# A tablespace owned by the bootstrap superuser.  test_user1 may create
# directory tables in it, but does not own it.
my $tblspc_dir = PostgreSQL::Test::Utils::tempdir;

# Create test roles.  Since PostgreSQL 15, PUBLIC may not create in schema
# public, so test_user1 needs a grant to create directory tables at all.
$node->safe_psql(
	'postgres',
	"SET client_encoding='utf8';
CREATE USER test_user1;
CREATE USER test_user2 SUPERUSER;
GRANT CREATE ON SCHEMA public TO test_user1;
CREATE TABLESPACE test_tblspc LOCATION '$tblspc_dir';
GRANT CREATE ON TABLESPACE test_tblspc TO test_user1;
");

# On-disk directory of a directory table.  pg_directory_table stores it
# relative to the data directory.
sub dir_path
{
	my $table = shift;

	my $location = $node->safe_psql('postgres',
		"SELECT dtlocation FROM pg_directory_table
		 WHERE dtrelid = '$table'::regclass;");
	return $node->data_dir . '/' . $location;
}

# Store one file in a directory table, as the bootstrap superuser.
sub add_file
{
	my ($table, $name, $content) = @_;

	$node->safe_psql('postgres',
		"COPY BINARY $table FROM PROGRAM 'printf $content' '$name';");
}

# Check that a directory table and its files are still there.
sub check_kept
{
	local $Test::Builder::Level = $Test::Builder::Level + 1;

	my ($table, $path) = @_;

	is( $node->safe_psql(
			'postgres',
			"SELECT relative_path, convert_from(content, 'UTF8')
			 FROM directory_table('$table') ORDER BY 1;"),
		"f1|$table",
		"$table and its file are kept");
	ok(-f "$path/f1", "file of $table is kept on disk");
}

# Check that a dropped directory table is gone from the catalog, and that its
# directory is removed or kept on disk.
sub check_dropped
{
	local $Test::Builder::Level = $Test::Builder::Level + 1;

	my ($table, $path, $files_kept) = @_;

	is( $node->safe_psql(
			'postgres',
			"SELECT count(*) FROM pg_class WHERE relname = '$table';"),
		'0',
		"$table is gone from pg_class");
	if ($files_kept)
	{
		ok(-f "$path/f1", "file of $table is kept on disk");
	}
	else
	{
		ok(!-e $path, "directory of $table is removed from disk");
	}
}

# Test CREATE DIRECTORY TABLE
($ret, $stdout, $stderr) =
$node->role_psql(
    'test_user1',
    'postgres',
    "CREATE DIRECTORY TABLE test_dir3;"
);
is($ret, 0, 'create directory table succeed');

($ret, $stdout, $stderr) =
$node->role_psql(
    'test_user2',
    'postgres',
    "CREATE DIRECTORY TABLE test_dir4;"
);
is($ret, 0, 'create directory table succeed');

($ret, $stdout, $stderr) =
$node->role_psql(
    'test_user1',
    'postgres',
    "CREATE DIRECTORY TABLE test_dir5 TABLESPACE test_tblspc;"
);
is($ret, 0, 'create directory table in a tablespace not owned succeed');

my %path;
foreach my $table (qw(test_dir1 test_dir2 test_dir3 test_dir4 test_dir5))
{
	$path{$table} = dir_path($table);
	add_file($table, 'f1', $table);
	ok(-f "$path{$table}/f1", "file of $table is on disk");
}

# Test DROP DIRECTORY TABLE
($ret, $stdout, $stderr) =
$node->role_psql(
    'test_user1',
    'postgres',
    "DROP DIRECTORY TABLE test_dir1 WITH CONTENT;"
);
is($ret, 3, 'user has no privileges to drop directory table');
like(
    $stderr,
    qr/must be owner of directory table test_dir1/,
    'expected error from user can not drop directory table'
);
check_kept('test_dir1', $path{test_dir1});

# Without WITH CONTENT, the files stay.
($ret, $stdout, $stderr) =
$node->role_psql(
    'test_user2',
    'postgres',
    "DROP DIRECTORY TABLE test_dir2;"
);
is($ret, 0, 'drop directory table succeed');
check_dropped('test_dir2', $path{test_dir2}, 1);

# test_user1 owns test_dir3 but not pg_default, which holds its files.
($ret, $stdout, $stderr) =
$node->role_psql(
    'test_user1',
    'postgres',
    "DROP DIRECTORY TABLE test_dir3 WITH CONTENT;"
);
is($ret, 0, 'drop directory table with content succeed');
check_dropped('test_dir3', $path{test_dir3}, 0);

($ret, $stdout, $stderr) =
$node->role_psql(
    'test_user1',
    'postgres',
    "DROP DIRECTORY TABLE test_dir4;"
);
is($ret, 3, 'user has no privileges to drop directory table');
like(
    $stderr,
    qr/must be owner of directory table test_dir4/,
    'expected error from user can not drop directory table'
);
check_kept('test_dir4', $path{test_dir4});

($ret, $stdout, $stderr) =
$node->role_psql(
    'test_user2',
    'postgres',
    "DROP DIRECTORY TABLE test_dir4 WITH CONTENT;"
);
is($ret, 0, 'drop directory table with content succeed');
check_dropped('test_dir4', $path{test_dir4}, 0);

($ret, $stdout, $stderr) =
$node->role_psql(
    'test_user2',
    'postgres',
    "DROP DIRECTORY TABLE test_dir1 WITH CONTENT;"
);
is($ret, 0, 'drop directory table with content succeed');
check_dropped('test_dir1', $path{test_dir1}, 0);

# A rolled-back DROP keeps the table and its files.
($ret, $stdout, $stderr) =
$node->role_psql(
    'test_user1',
    'postgres',
    "BEGIN; DROP DIRECTORY TABLE test_dir5 WITH CONTENT; ROLLBACK;"
);
is($ret, 0, 'rolled-back drop directory table succeed');
check_kept('test_dir5', $path{test_dir5});

# The owner drops it from a tablespace owned by someone else.
($ret, $stdout, $stderr) =
$node->role_psql(
    'test_user1',
    'postgres',
    "DROP DIRECTORY TABLE test_dir5 WITH CONTENT;"
);
is($ret, 0,
	'drop directory table with content in a tablespace not owned succeed');
check_dropped('test_dir5', $path{test_dir5}, 0);

# cleanup
reset_pg_hba($node, 'trust');
$node->safe_psql(
    'postgres',
    "DROP TABLESPACE test_tblspc;
    REVOKE CREATE ON SCHEMA public FROM test_user1;
    DROP USER test_user1;
    DROP USER test_user2;
");

done_testing();
