!\retcode yes | gpexpand -c;

!\retcode gpshrink -c;

!\retcode rm -r /tmp/datadirs/;

-- expand one segment and shrink 
!\retcode echo "localhost|localhost|7008|/tmp/datadirs/dbfast4/demoDataDir3|9|3|p
localhost|localhost|7009|/tmp/datadirs/dbfast_mirror4/demoDataDir3|10|3|m" > /tmp/testexpand;

create table test(a int);

insert into test select i from generate_series(1,100) i;

select gp_segment_id, count(*) from test group by gp_segment_id;

select count(*) from gp_segment_configuration;

select policytype, numsegments, distkey from gp_distribution_policy d, pg_class c where c.relname='test' and  c.oid=d.localoid;

!\retcode gpexpand -i /tmp/testexpand;

!\retcode gpexpand -i /tmp/testexpand;

select gp_segment_id, count(*) from test group by gp_segment_id;

select count(*) from gp_segment_configuration;

select policytype, numsegments, distkey from gp_distribution_policy d, pg_class c where c.relname='test' and  c.oid=d.localoid;

!\retcode gpshrink -i /tmp/testexpand;

!\retcode gpshrink -i /tmp/testexpand;

select gp_segment_id, count(*) from test group by gp_segment_id;

select count(*) from gp_segment_configuration;

select policytype, numsegments, distkey from gp_distribution_policy d, pg_class c where c.relname='test' and  c.oid=d.localoid;

!\retcode yes | gpexpand -c;

!\retcode gpshrink -c;

!\retcode rm -r /tmp/datadirs/;

drop table test;


-- expand one segment and shrink 
!\retcode echo "localhost|localhost|7008|/tmp/datadirs/dbfast4/demoDataDir3|9|3|p
localhost|localhost|7009|/tmp/datadirs/dbfast_mirror4/demoDataDir3|10|3|m" > /tmp/testexpand;

create table test_partitioned (a int, b int) partition by range (b) (start(1) end(101) every(20),default partition def);

insert into test_partitioned select i,i from generate_series(1,100) i;

select gp_segment_id, count(*) from test_partitioned group by gp_segment_id;

select count(*) from gp_segment_configuration;

select policytype, numsegments, distkey from gp_distribution_policy d, pg_class c where c.relname='test_partitioned' and  c.oid=d.localoid;

select policytype, numsegments, distkey from gp_distribution_policy d, pg_class c where c.relname='test_partitioned_1_prt_2' and  c.oid=d.localoid;

!\retcode gpexpand -i /tmp/testexpand;

!\retcode gpexpand -i /tmp/testexpand;

select gp_segment_id, count(*) from test_partitioned group by gp_segment_id;

select count(*) from gp_segment_configuration;

select policytype, numsegments, distkey from gp_distribution_policy d, pg_class c where c.relname='test_partitioned' and  c.oid=d.localoid;

select policytype, numsegments, distkey from gp_distribution_policy d, pg_class c where c.relname='test_partitioned_1_prt_2' and  c.oid=d.localoid;

!\retcode gpshrink -i /tmp/testexpand;

!\retcode gpshrink -i /tmp/testexpand;

select gp_segment_id, count(*) from test_partitioned group by gp_segment_id;

select count(*) from gp_segment_configuration;

select policytype, numsegments, distkey from gp_distribution_policy d, pg_class c where c.relname='test_partitioned' and  c.oid=d.localoid;

select policytype, numsegments, distkey from gp_distribution_policy d, pg_class c where c.relname='test_partitioned_1_prt_2' and  c.oid=d.localoid;

drop table test_partitioned;

!\retcode yes | gpexpand -c;

!\retcode gpshrink -c;

!\retcode rm -r /tmp/datadirs/;


-- expand two segment and shrink
!\retcode echo "localhost|localhost|7008|/tmp/datadirs/dbfast4/demoDataDir3|9|3|p
localhost|localhost|7009|/tmp/datadirs/dbfast_mirror4/demoDataDir3|10|3|m
localhost|localhost|7010|/tmp/datadirs/dbfast5/demoDataDir4|11|4|p
localhost|localhost|7011|/tmp/datadirs/dbfast_mirror5/demoDataDir4|12|4|m" > /tmp/testexpand;

create table test(a int);

insert into test select i from generate_series(1,100) i;

select gp_segment_id, count(*) from test group by gp_segment_id;

select count(*) from gp_segment_configuration;

select policytype, numsegments, distkey from gp_distribution_policy d, pg_class c where c.relname='test' and  c.oid=d.localoid;

!\retcode gpexpand -i /tmp/testexpand;

!\retcode gpexpand -i /tmp/testexpand;

select gp_segment_id, count(*) from test group by gp_segment_id;

select count(*) from gp_segment_configuration;

select policytype, numsegments, distkey from gp_distribution_policy d, pg_class c where c.relname='test' and  c.oid=d.localoid;

!\retcode gpshrink -i /tmp/testexpand;

!\retcode gpshrink -i /tmp/testexpand;

select gp_segment_id, count(*) from test group by gp_segment_id;

select count(*) from gp_segment_configuration;

select policytype, numsegments, distkey from gp_distribution_policy d, pg_class c where c.relname='test' and  c.oid=d.localoid;

drop table test;

!\retcode yes | gpexpand -c;

!\retcode gpshrink -c;

!\retcode rm -r /tmp/datadirs/;

-- gpshrink must not remove the segments until all tables are shrunk
!\retcode echo "localhost|localhost|7008|/tmp/datadirs/dbfast4/demoDataDir3|9|3|p
localhost|localhost|7009|/tmp/datadirs/dbfast_mirror4/demoDataDir3|10|3|m" > /tmp/testexpand;

create table test(a int);

insert into test select i from generate_series(1,100) i;

!\retcode gpexpand -i /tmp/testexpand;

!\retcode gpexpand -i /tmp/testexpand;

-- foreign and external tables created on 4 segments must not stop the
-- removal of the segments
create readable external web table test_ext_r (a text) execute 'echo 1' format 'text';

create writable external web table test_ext_w (a int) execute 'cat > /dev/null' format 'text';

create foreign data wrapper test_fdw;

create server test_fdw_server foreign data wrapper test_fdw options (mpp_execute 'all segments');

create foreign table test_ft (a int) server test_fdw_server;

-- a database dropped after the shrink setup must not stop the shrink
create database gpshrink_dropped_db;

!\retcode psql -d gpshrink_dropped_db -c 'create table t(a int); insert into t select generate_series(1,100)';

!\retcode gpshrink -i /tmp/testexpand;

drop database gpshrink_dropped_db;

-- stop at the end time, before all tables are shrunk: a lock makes the
-- shrink of table test wait until the end time.  That is not an error.
1: begin;
1: lock table test in access share mode;

!\retcode gpshrink -i /tmp/testexpand -d 0:0:5;

1: end;

select count(*) from gp_segment_configuration;

select count(*) from test;

-- a table that fails to shrink
alter table test rename to test_renamed;

!\retcode gpshrink -i /tmp/testexpand;

select count(*) from gp_segment_configuration;

select policytype, numsegments, distkey from gp_distribution_policy d, pg_class c where c.relname='test_renamed' and  c.oid=d.localoid;

select count(*) from test_renamed;

alter table test_renamed rename to test;

-- a table created after the shrink setup is not in gpshrink.status_detail
create table test_new(a int);

insert into test_new select i from generate_series(1,100) i;

!\retcode gpshrink -i /tmp/testexpand;

select count(*) from gp_segment_configuration;

select policytype, numsegments, distkey from gp_distribution_policy d, pg_class c where c.relname='test_new' and  c.oid=d.localoid;

alter table test_new shrink table to 3;

-- now all tables are shrunk and the segments are removed
!\retcode gpshrink -i /tmp/testexpand;

select gp_segment_id, count(*) from test group by gp_segment_id;

select gp_segment_id, count(*) from test_new group by gp_segment_id;

select count(*) from gp_segment_configuration;

select policytype, numsegments, distkey from gp_distribution_policy d, pg_class c where c.relname='test' and  c.oid=d.localoid;

select c.relname, numsegments from gp_distribution_policy d, pg_class c where c.relname in ('test_ext_r', 'test_ext_w', 'test_ft') and c.oid=d.localoid;

select count(*) from test_ext_r;

insert into test_ext_w select i from generate_series(1,100) i;

drop table test;

drop table test_new;

drop external table test_ext_r;

drop external table test_ext_w;

drop foreign table test_ft;

drop server test_fdw_server;

drop foreign data wrapper test_fdw;

!\retcode yes | gpexpand -c;

!\retcode gpshrink -c;

!\retcode rm -r /tmp/datadirs/;
