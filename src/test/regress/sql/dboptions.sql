--
-- Test create/alter database options
--

-- Test CONNECTION LIMIT

-- create a regular user as superusers are exempt from limits
create user connlimit_test_user;
-- add created user to pg_hba.conf
\! echo "local    all         connlimit_test_user         trust" >> $COORDINATOR_DATA_DIRECTORY/pg_hba.conf
select pg_reload_conf();

create database limitdb connection limit 1;
select -1 as gp_segment_id, datconnlimit from pg_database where datname='limitdb'
union
select gp_segment_id, datconnlimit from gp_dist_random('pg_database') where datname='limitdb'
order by gp_segment_id;

-- Ensure that the db connection limit is not enforced on the segment. We check
-- this by ensuring that a multi-slice plan, exceeding the connection limit on
-- the segment can execute.
\! psql -h /tmp limitdb -c 'grant all on schema public to connlimit_test_user;'
\! psql -h /tmp limitdb -U connlimit_test_user -c 'create table tbl(i int);'
\! psql -h /tmp limitdb -U connlimit_test_user -c 'select count(*) from tbl t1, tbl t2;'

alter database limitdb connection limit 2;
select -1 as gp_segment_id, datconnlimit from pg_database where datname='limitdb'
union
select gp_segment_id, datconnlimit from gp_dist_random('pg_database') where datname='limitdb'
order by gp_segment_id;

alter database limitdb with connection limit 0;

-- should fail, because the connection limit is 0
\! psql -h /tmp limitdb -Xc "select 'connected'" -U connlimit_test_user

-- Test ALLOW_CONNECTIONS
create database limitdb2 allow_connections = true;
select -1 as gp_segment_id, datconnlimit, datallowconn from pg_database where datname='limitdb2'
union
select gp_segment_id, datconnlimit, datallowconn from gp_dist_random('pg_database') where datname='limitdb2'
order by gp_segment_id;

alter database limitdb2 with allow_connections = false;
select -1 as gp_segment_id, datconnlimit, datallowconn from pg_database where datname='limitdb2'
union
select gp_segment_id, datconnlimit, datallowconn from gp_dist_random('pg_database') where datname='limitdb2'
order by gp_segment_id;

-- should fail, as we have disallowed connections
\! psql -h /tmp limitdb2 -Xc "select 'connected'" -U connlimit_test_user

-- Test IS_TEMPLATE
create database templatedb is_template=true;
select -1 as gp_segment_id, datistemplate from pg_database where datname = 'templatedb'
union
select gp_segment_id, datistemplate from gp_dist_random('pg_database') where datname = 'templatedb'
order by gp_segment_id;

\c templatedb
create table templatedb_table(i int);

\c regression
create database copieddb template templatedb;

\c copieddb
-- check that the table is carried over from the template
\d templatedb_table
\c regression

-- cannot drop a template database
drop database templatedb;

alter database templatedb with is_template=false;
select -1 as gp_segment_id, datistemplate from pg_database where datname = 'templatedb'
union
select gp_segment_id, datistemplate from gp_dist_random('pg_database') where datname = 'templatedb'
order by gp_segment_id;

-- Test ALTER DATABASE with funny characters. (There used to be a quoting
-- bug in dispatching ALTER DATABASE .. CONNECTION LIMIT.)
alter database limitdb rename to "limit_evil_'""_db";
alter database "limit_evil_'""_db" connection limit 3;
select -1 as gp_segment_id, datconnlimit from pg_database where datname like 'limit%db'
union
select gp_segment_id, datconnlimit from gp_dist_random('pg_database') where datname like 'limit%db'
order by gp_segment_id;

-- re-allow connections to avoid downstream pg_upgrade --check test error
alter database limitdb2 with allow_connections = true;
-- remove rule from pg_hba.conf for connlimit_test_user
\! sed -i '$ d' $COORDINATOR_DATA_DIRECTORY/pg_hba.conf
select pg_reload_conf();

--
-- Test CREATE DATABASE from a template with append-optimized tables.
-- The WAL_LOG strategy, which is the default, copies heap tables block by
-- block through the buffer manager. AO tables keep their data in segment
-- files that are not forks, those are copied file by file.
--
create database createdb_ao_tpl;
\c createdb_ao_tpl
create table t_heap (id int) distributed by (id);
create table t_ao (id int, v text) using ao_row distributed by (id);
create index t_ao_idx on t_ao (id);
create table t_aoco (id int, v text) using ao_column distributed by (id);
create table t_ao_empty (id int) using ao_row distributed by (id);
create unlogged table t_ao_unlogged (id int) using ao_row distributed by (id);
insert into t_heap select generate_series(1, 100);
insert into t_ao select g, 'row ' || g from generate_series(1, 1000) g;
delete from t_ao where id % 10 = 0;
insert into t_aoco select g, 'row ' || g from generate_series(1, 1000) g;
-- a column added later has its own segment files
alter table t_aoco add column c int default 7;
insert into t_aoco select g, 'row ' || g, g from generate_series(1001, 1100) g;
insert into t_ao_unlogged select generate_series(1, 100);
\c regression
-- default strategy
create database createdb_ao_new template createdb_ao_tpl;
\c createdb_ao_new
select count(*) from t_heap;
select count(*) from t_ao;
select count(*), sum(c) from t_aoco;
select count(*) from t_ao_empty;
select count(*) from t_ao_unlogged;
set enable_seqscan = off;
select count(*) from t_ao where id between 1 and 100;
reset enable_seqscan;
-- the copied tables can be written to, without touching the template
insert into t_ao select g, 'new' from generate_series(2001, 2100) g;
insert into t_aoco select g, 'new', g from generate_series(2001, 2100) g;
select count(*) from t_ao;
select count(*) from t_aoco;
\c createdb_ao_tpl
select count(*) from t_ao;
select count(*) from t_aoco;
\c regression
-- explicit strategies
create database createdb_ao_wal template createdb_ao_tpl strategy wal_log;
\c createdb_ao_wal
select count(*) from t_ao;
select count(*), sum(c) from t_aoco;
\c regression
create database createdb_ao_copy template createdb_ao_tpl strategy file_copy;
\c createdb_ao_copy
select count(*) from t_ao;
select count(*), sum(c) from t_aoco;
\c regression
drop database createdb_ao_new;
drop database createdb_ao_wal;
drop database createdb_ao_copy;
drop database createdb_ao_tpl;
