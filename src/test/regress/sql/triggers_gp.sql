--
-- Extra GPDB tests for triggers
--
-- We generally claim that triggers are not supported in Cloudberry, period.
-- But row-level AFTER triggers actually do work to some extent, even though
-- we've never documented how exactly they behave. This file covers those
-- cases.
--
-- The upstream tests in 'triggers' have pretty good coverage for these, too,
-- but it also tests a lot of cases that just error out in GPDB, so that it's
-- hard to follow which tests are behaving reasonably and which ones are not.
-- This file aims to cover the things that behave sanely, even though we don't
-- officially support anything to do with triggers.
--
-- Even though we claim that triggers are not supported in Greenplum, users
-- were still allowed to create them. As such, restoring from GP6 that has
-- triggers will cause issues; we now have a new GUC gp_enable_statement_trigger
-- to let pg_restore by pass this issue and create the trigger anyway.
--

create or replace function insert_notice_trig() returns trigger as $$
  begin
    raise notice 'insert trigger fired on % for %', TG_TABLE_NAME, TG_OP;
    return new;
  end;
$$ language plpgsql;

create or replace function update_notice_trig() returns trigger as $$
  begin
    raise notice 'update trigger fired on % for %', TG_TABLE_NAME, TG_OP;
    return new;
  end;
$$ language plpgsql;

create or replace function delete_notice_trig() returns trigger as $$
  begin
    raise notice 'delete trigger fired on % for %', TG_TABLE_NAME, TG_OP;
    return new;
  end;
$$ language plpgsql;

--
-- Simple non-partitioned case.
--

create table trigtest (nonkey int, distkey int)
  distributed by (distkey);
create trigger trig_ins_after after insert on trigtest
  for each row execute procedure insert_notice_trig();
create trigger trig_upd_after after update on trigtest
  for each row execute procedure update_notice_trig();
create trigger trig_del_after after delete on trigtest
  for each row execute procedure delete_notice_trig();

-- Inserts. Should fire the INSERT trigger.
insert into trigtest values (1, 1);
insert into trigtest values (2, 2);

-- Update non-key column. Should fire the UPDATE trigger.
update trigtest set nonkey = 3 where nonkey = 1;

-- Update distribution key column. Throws an error, currently.
update trigtest set distkey = 3 where distkey = 1;

-- Should fire the DELETE trigger.
delete from trigtest where nonkey = 2;

--
-- Triggers on a partitioned table
--

create table parted_trig (partkey int, nonkey int, distkey int)
  partition by list (partkey) distributed by (distkey);
create table parted_trig1 partition of parted_trig for values in (1);
create table parted_trig2 partition of parted_trig for values in (2);
create table parted_trig3 partition of parted_trig for values in (3);
create table parted_trig4 partition of parted_trig for values in (4,5) partition by list (partkey);
create table parted_trig4_1 partition of parted_trig4 for values in (4);
create table parted_trig4_2 partition of parted_trig4 for values in (5);

/* Could create similar structure with this legacy GPDB syntax:
create table parted_trig (partkey int, nonkey int, distkey int)
  distributed by (distkey)
  partition by range (partkey) (start (1) end (5) every (1));
*/

create trigger trig_ins_after after insert on parted_trig
  for each row execute procedure insert_notice_trig();
create trigger trig_del_after after delete on parted_trig
  for each row execute procedure delete_notice_trig();

-- Inserts. Should fire the INSERT trigger.
insert into parted_trig values (1, 1, 1);
insert into parted_trig values (2, 2, 2);
insert into parted_trig values (5, 5, 5);

-- Have an UPDATE trigger on the middle level partition.
create trigger trig_upd_after after update on parted_trig4
  for each row execute procedure update_notice_trig();

-- Update distribution key column on each level partition. Throws an error, currently.
update parted_trig set distkey = 4 where distkey = 5;
update parted_trig4 set distkey = 4 where distkey = 5;
update parted_trig4_1 set distkey = 4 where distkey = 5;

drop trigger trig_upd_after on parted_trig4;

-- Have an UPDATE trigger on a leaf partition.
create trigger trig_upd_after after update on parted_trig4_1
  for each row execute procedure update_notice_trig();

-- Update distribution key column on each level partition. Throws an error, currently.
update parted_trig set distkey = 3 where distkey = 4;
update parted_trig4 set distkey = 3 where distkey = 4;
update parted_trig4_1 set distkey = 3 where distkey = 4;

drop trigger trig_upd_after on parted_trig4_1;

-- Have an UPDATE trigger on the top level partition.
create trigger trig_upd_after after update on parted_trig
  for each row execute procedure update_notice_trig();

-- Update non-key column. Should fire the UPDATE trigger.
update parted_trig set nonkey = 3 where nonkey = 1;

-- Update distribution key column on each level partition. Throws an error, currently.
update parted_trig set distkey = 3 where distkey = 1;
update parted_trig4 set distkey = 3 where distkey = 1;
update parted_trig4_1 set distkey = 3 where distkey = 1;

-- Update partitioning key column. Should fire the DELETE+INSERT triggers,
-- like in PostgreSQL.
update parted_trig set partkey = 3 where partkey = 1;

-- Update everything in one statement. Throws an error, currently, because
-- updating the distribution key is not allowed.
update parted_trig set partkey = partkey + 1, distkey = distkey + 1;

-- Should fire the DELETE trigger.
delete from parted_trig where nonkey = 2;

--
-- Add GUC test to enable statement trigger
-- default GUC value is off
--
SET gp_enable_statement_trigger = on;

CREATE TABLE main_table_gp (a int, b int);
CREATE FUNCTION trigger_func_gp() RETURNS trigger LANGUAGE plpgsql AS '
BEGIN
	RAISE NOTICE ''trigger_func(%) called: action = %, when = %, level = %'', TG_ARGV[0], TG_OP, TG_WHEN, TG_LEVEL;
	RETURN NULL;
END;';
-- We do not drop the trigger since this is used as part of the dump and restore testing of ICW
CREATE TRIGGER before_ins_stmt_trig_gp BEFORE INSERT ON main_table_gp
FOR EACH STATEMENT EXECUTE PROCEDURE trigger_func_gp('before_ins_stmt');

SET gp_enable_statement_trigger = off;
-- Triggers on AO/CO table.
-- Currently disabled.
--
create table trigtest_ao(a int) using ao_row;
create table trigtest_co(a int) using ao_column;
create trigger trig_ao after insert on trigtest_ao for each row execute function insert_notice_trig();
create trigger trig_co after insert on trigtest_co for each row execute function insert_notice_trig();
insert into trigtest_ao values(1);
insert into trigtest_co values(1);

--
-- refint's check_foreign_key() cascading an UPDATE that sets the key to
-- NULL (CVE-2026-6637).  The trigger runs on the segment that holds the
-- row; it used to crash that segment and must now fail with an error.
--
\getenv libdir PG_LIBDIR
\getenv dlsuffix PG_DLSUFFIX
\set refintlib :libdir '/refint' :dlsuffix
create function trigtest_check_foreign_key() returns trigger
  as :'refintlib', 'check_foreign_key' language c;
create table trigtest_refint_pk (id int, pkey1 int) distributed by (id);
create table trigtest_refint_fk (id int, fkey1 int) distributed by (id);
insert into trigtest_refint_pk values (1, 10);
insert into trigtest_refint_fk values (1, 10);
create trigger trigtest_refint_cascade before delete or update on trigtest_refint_pk
  for each row execute procedure
  trigtest_check_foreign_key(1, 'cascade', 'pkey1', 'trigtest_refint_fk', 'fkey1');
update trigtest_refint_pk set pkey1 = null where id = 1;
-- the segment is still up and the rows are unchanged
select * from trigtest_refint_pk;
select * from trigtest_refint_fk;
drop table trigtest_refint_pk, trigtest_refint_fk;
drop function trigtest_check_foreign_key();

--
-- A cross-partition UPDATE on a partitioned table referenced by a foreign key
-- fires the root table's AFTER UPDATE trigger, which can't fetch the old
-- tuple from an append-optimized source partition.  It is skipped, like the
-- other AFTER ROW triggers on append-optimized tables.
--
create table crosspart_fk (id int, d int, primary key (id, d))
  distributed by (id) partition by range (d);
create table crosspart_fk_heap partition of crosspart_fk for values from (0) to (10) using heap;
create table crosspart_fk_ao partition of crosspart_fk for values from (10) to (20) using ao_row;
create table crosspart_fk_co partition of crosspart_fk for values from (20) to (30) using ao_column;
create table crosspart_fk_dst partition of crosspart_fk for values from (40) to (50) using heap;
create table crosspart_fk_ref (id int, d int, foreign key (id, d) references crosspart_fk)
  distributed by (id);
insert into crosspart_fk values (1, 1), (2, 11), (3, 21);
update crosspart_fk set d = 41 where id = 1;
update crosspart_fk set d = 42 where id = 2;
update crosspart_fk set d = 43 where id = 3;
select tableoid::regclass, * from crosspart_fk order by id;
drop table crosspart_fk_ref;
drop table crosspart_fk;
