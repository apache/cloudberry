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

use strict;
use warnings;

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('toolkit_upgrade');
$node->init;
$node->start;

my $default_version = $node->safe_psql(
	'postgres', q{
SELECT default_version FROM pg_available_extensions WHERE name = 'gp_toolkit'
});
is($default_version, '2.0', 'main uses its own extension version series');

# Add every new supported REL_2_STABLE release here along with its bridge.
my @source_versions = qw(1.0 1.1 1.2 1.3 1.4 1.5 1.6 1.7);
for my $version (@source_versions)
{

	is( $node->safe_psql(
			'postgres', qq{
SELECT count(*) FROM pg_extension_update_paths('gp_toolkit')
WHERE source = '$version' AND target = '$default_version' AND path IS NOT NULL
}),
		'1',
		"update path from $version to the default version");
}

# Compare member identities and function/view definitions after a native
# upgrade with a fresh installation. OIDs may differ between installations.
my $members_sql = q{
SELECT pg_describe_object(d.classid, d.objid, d.objsubid),
       CASE WHEN d.classid = 'pg_proc'::regclass
            THEN pg_get_functiondef(d.objid)
            WHEN d.classid = 'pg_class'::regclass
                 AND c.relkind IN ('v', 'm')
            THEN pg_get_viewdef(d.objid)
            ELSE '' END
FROM pg_depend d
JOIN pg_extension e ON e.oid = d.refobjid
LEFT JOIN pg_class c ON d.classid = 'pg_class'::regclass AND c.oid = d.objid
WHERE d.refclassid = 'pg_extension'::regclass
  AND e.extname = 'gp_toolkit' AND d.deptype = 'e'
ORDER BY 1
};
my $version_sql = q{
SELECT extversion FROM pg_extension WHERE extname = 'gp_toolkit'
};
my $obsolete_function_sql = q{
SELECT to_regprocedure('gp_toolkit.pg_create_mdb_admin_role()') IS NULL
};

$node->safe_psql('postgres', 'CREATE EXTENSION gp_toolkit');
is($node->safe_psql('postgres', $version_sql),
	$default_version, 'fresh installation uses the default version');
is($node->safe_psql('postgres', $obsolete_function_sql),
	't', 'fresh installation does not expose the obsolete function');
my $fresh_members = $node->safe_psql('postgres', $members_sql);
is( $node->safe_psql(
		'postgres', q{
SELECT count(*) FROM pg_roles WHERE oid = 8067 OR rolname = 'mdb_admin'
}),
	'0',
	'reserving the legacy OID does not create a role on fresh installs');

# Native installs use the schema handling introduced in 1.3. Older versions
# own their schema and are only checked for an update path above.
for my $version (qw(1.3 1.4 1.5 1.6))
{
	$node->safe_psql(
		'postgres', qq{
DROP EXTENSION gp_toolkit;
CREATE EXTENSION gp_toolkit VERSION '$version';
ALTER EXTENSION gp_toolkit UPDATE;
});
	is($node->safe_psql('postgres', $version_sql),
		$default_version, "native $version updates to the default version");
	is( $node->safe_psql('postgres', $members_sql),
		$fresh_members,
		"native $version update and fresh installation have the same member definitions"
	);
}
$node->stop;

# Restore only the objects that differ in REL_2_STABLE 1.7. This exercises the
# actual binary-upgrade extension helper and C validator, without depending on
# a second server installation or unrelated full-cluster upgrade requirements.
# Use coordinator identity while restoring, so new objects can receive OIDs.
my $restore = PostgreSQL::Test::Cluster->new('toolkit_restore');
$restore->init;
command_ok(
	[
		'pg_ctl',
		'-D',
		$restore->data_dir,
		'-l',
		$restore->logfile,
		'-o',
		'-b -c gp_role=utility -c maintenance_mode=on '
		  . '--gp_dbid='
		  . $restore->dbid
		  . ' --gp_contentid=-1',
		'-w',
		'start'
	],
	'start target in binary-upgrade mode');
$restore->_update_pid(1);

$restore->safe_psql(
	'postgres', q{
SELECT binary_upgrade_set_next_pg_namespace_oid('16384'::oid, 'gp_toolkit'::text);
CREATE SCHEMA gp_toolkit;
SELECT binary_upgrade_create_empty_extension(
    'gp_toolkit', 'gp_toolkit', false, '1.7', NULL, NULL, ARRAY[]::text[]);
SET check_function_bodies = off;
CREATE FUNCTION gp_toolkit.pg_create_mdb_admin_role()
RETURNS oid AS 'gp_toolkit.so', 'pg_create_mdb_admin_role'
LANGUAGE C STRICT;
ALTER EXTENSION gp_toolkit ADD FUNCTION gp_toolkit.pg_create_mdb_admin_role();
SELECT binary_upgrade_set_next_pg_authid_oid('8067'::oid, 'mdb_admin'::text);
CREATE ROLE mdb_admin;
CREATE ROLE toolkit_operator;
GRANT mdb_admin TO toolkit_operator;

-- Restore ownership and ACLs while still in binary-upgrade mode. Use
-- separate objects: an owner's ACL does not get a separate ACL dependency.
CREATE FUNCTION public.toolkit_owned() RETURNS integer
LANGUAGE sql AS 'SELECT 1';
ALTER FUNCTION public.toolkit_owned() OWNER TO mdb_admin;
CREATE FUNCTION public.toolkit_acl() RETURNS integer
LANGUAGE sql AS 'SELECT 1';
REVOKE ALL ON FUNCTION public.toolkit_acl() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.toolkit_acl() TO mdb_admin;
});

my ($ret, $stdout, $stderr) = $restore->psql(
	'postgres', q{
\set VERBOSITY verbose
SELECT binary_upgrade_set_next_pg_authid_oid('8067'::oid, 'toolkit_collision'::text);
CREATE ROLE toolkit_collision;
});
isnt($ret, 0, 'binary restore cannot create a second role with OID 8067');
like(
	$stderr,
	qr/23505:.*pg_authid_oid_index/,
	'the role OID unique index rejects the collision');

# Inspect and update in ordinary utility mode, as after a cluster upgrade.
$restore->stop;
$restore->start;
is($restore->safe_psql('postgres', $version_sql),
	'1.7', 'binary restore preserves the REL_2_STABLE extension version');
is($restore->safe_psql('postgres', $obsolete_function_sql),
	'f', 'binary restore validates and creates the old C declaration');

($ret, $stdout, $stderr) = $restore->psql(
	'postgres', q{
\set VERBOSITY verbose
SELECT gp_toolkit.pg_create_mdb_admin_role();
});
isnt($ret, 0, 'the compatibility function cannot provision the old role');
like(
	$stderr,
	qr/0A000:.*pg_create_mdb_admin_role is not supported/,
	'the compatibility function reports feature_not_supported');
like($stderr, qr/pg_manage_resource_groups/,
	'the error points to the replacement predefined role');

$restore->safe_psql(
	'postgres', q{
CREATE VIEW public.toolkit_dependency AS
SELECT gp_toolkit.pg_create_mdb_admin_role();
});
($ret, $stdout, $stderr) = $restore->psql(
	'postgres', q{
\set VERBOSITY verbose
ALTER EXTENSION gp_toolkit UPDATE;
});
isnt($ret, 0, 'the bridge refuses to drop dependent user objects');
like($stderr, qr/2BP01:/, 'the bridge reports dependent_objects_still_exist');
is($restore->safe_psql('postgres', $version_sql),
	'1.7', 'a blocked update preserves the source version');
$restore->safe_psql('postgres', 'DROP VIEW public.toolkit_dependency');

$restore->safe_psql('postgres', 'ALTER EXTENSION gp_toolkit UPDATE');
is($restore->safe_psql('postgres', $version_sql),
	$default_version, 'restored 1.7 updates to the default version');
is($restore->safe_psql('postgres', $obsolete_function_sql),
	't', 'the bridge removes the obsolete SQL function');
is( $restore->safe_psql(
		'postgres', q{
SELECT oid FROM pg_roles WHERE rolname = 'mdb_admin'
}),
	'8067',
	'the bridge preserves the restored role');
is( $restore->safe_psql(
		'postgres', q{
SELECT pg_has_role('toolkit_operator', 'mdb_admin', 'MEMBER'),
       pg_has_role('toolkit_operator', 'pg_manage_resource_groups', 'MEMBER')
}),
	't|f',
	'the bridge does not change cluster-wide role memberships');

# The fixed OID is below FirstUnpinnedObjectId, but this restored role must
# retain ordinary dependency tracking and role-administration semantics.
($ret, $stdout, $stderr) = $restore->psql(
	'postgres', q{
\set VERBOSITY verbose
SET ROLE toolkit_operator;
DROP ROLE mdb_admin;
});
isnt($ret, 0, 'unpinning does not let an ordinary member drop the role');
like($stderr, qr/42501:/, 'role deletion still enforces privileges');

is( $restore->safe_psql(
		'postgres', q{
SELECT objid::regprocedure, deptype
FROM pg_shdepend
WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND classid = 'pg_proc'::regclass
  AND objid IN ('public.toolkit_owned()'::regprocedure,
                'public.toolkit_acl()'::regprocedure)
  AND refclassid = 'pg_authid'::regclass AND refobjid = 8067
ORDER BY objid::regprocedure::text
}),
	"toolkit_acl()|a\ntoolkit_owned()|o",
	'binary restore records ACL and ownership dependencies on mdb_admin');

($ret, $stdout, $stderr) = $restore->psql(
	'postgres', q{
\set VERBOSITY verbose
DROP ROLE mdb_admin;
});
isnt($ret, 0, 'owned objects and privileges prevent premature role deletion');
like(
	$stderr,
	qr/2BP01:.*objects depend on it/,
	'role deletion is blocked by dependencies rather than pinning');

$restore->safe_psql('postgres',
	'REASSIGN OWNED BY mdb_admin TO toolkit_operator');
is( $restore->safe_psql(
		'postgres', q{
SELECT proowner::regrole FROM pg_proc
WHERE oid = 'public.toolkit_owned()'::regprocedure
}),
	'toolkit_operator',
	'REASSIGN OWNED transfers the restored object');

$restore->safe_psql(
	'postgres', q{
CREATE FUNCTION public.toolkit_drop_owned() RETURNS integer
LANGUAGE sql AS 'SELECT 1';
ALTER FUNCTION public.toolkit_drop_owned() OWNER TO mdb_admin;
DROP OWNED BY mdb_admin;
});
is( $restore->safe_psql(
		'postgres', q{
SELECT to_regprocedure('public.toolkit_drop_owned()') IS NULL,
       to_regprocedure('public.toolkit_owned()') IS NOT NULL,
       has_function_privilege('mdb_admin', 'public.toolkit_acl()', 'EXECUTE')
}),
	't|t|f',
	'DROP OWNED removes owned objects and ACLs, preserving reassigned objects'
);
is( $restore->safe_psql(
		'postgres', q{
SELECT count(*) FROM pg_shdepend
WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND classid = 'pg_proc'::regclass
  AND refclassid = 'pg_authid'::regclass AND refobjid = 8067
}),
	'0',
	'role cleanup removes function dependencies');
$restore->safe_psql('postgres', 'DROP ROLE mdb_admin');
is( $restore->safe_psql(
		'postgres', 'SELECT count(*) FROM pg_roles WHERE oid = 8067'),
	'0',
	'the restored role can be dropped after cleaning up dependencies');

$restore->safe_psql('postgres', 'CREATE ROLE mdb_admin');
is( $restore->safe_psql(
		'postgres', q{
SELECT oid >= 16384, rolsuper, rolcreaterole,
       pg_has_role('mdb_admin', 'pg_manage_resource_groups', 'MEMBER')
FROM pg_roles WHERE rolname = 'mdb_admin'
}),
	't|f|f|f',
	'recreating the name gets a normal OID and no administrative privileges');
$restore->safe_psql('postgres', 'DROP ROLE mdb_admin');

($ret, $stdout, $stderr) = $restore->psql(
	'postgres', q{
DROP ROLE pg_manage_resource_groups;
});
isnt($ret, 0, 'the predefined replacement role remains pinned');
like(
	$stderr,
	qr/required by the database system/,
	'the exception does not unpin other predefined roles');
$restore->stop;

done_testing();
