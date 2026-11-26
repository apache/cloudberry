# Copyright (c) 2026, PostgreSQL Global Development Group

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('bloom_vacuum_stats');
$node->init;
$node->append_conf('postgresql.conf', 'autovacuum = off');
$node->start;
$node->safe_psql('postgres', q{
CREATE EXTENSION bloom;
CREATE TABLE bloom_work (a int, b int);
CREATE INDEX bloom_work_idx ON bloom_work USING bloom (a, b);
INSERT INTO bloom_work SELECT g, g FROM generate_series(1, 50000) g;
DELETE FROM bloom_work;
VACUUM (INDEX_CLEANUP ON) bloom_work;
});
my $sql = q{SELECT pages_deleted FROM pg_stat_vacuum_indexes
            WHERE indexrelname = 'bloom_work_idx'};
my $pages = $node->safe_psql('postgres', $sql);
cmp_ok($pages, '>', 0, 'Bloom counts newly deleted pages');
is($node->safe_psql('postgres', q{
SELECT tuples_deleted FROM pg_stat_vacuum_indexes
 WHERE indexrelname = 'bloom_work_idx'
}), '50000', 'Bloom counts deleted tuples');
$node->safe_psql('postgres', 'VACUUM (INDEX_CLEANUP ON) bloom_work');
is($node->safe_psql('postgres', $sql), $pages,
   'repeated cleanup does not count deleted pages twice');
$node->safe_psql('postgres', q{
INSERT INTO bloom_work SELECT g, g FROM generate_series(1, 50000) g;
DELETE FROM bloom_work;
VACUUM (INDEX_CLEANUP ON) bloom_work;
});
cmp_ok($node->safe_psql('postgres', $sql), '>', $pages,
   'deleting reused pages counts new work');
$node->stop;
done_testing();
