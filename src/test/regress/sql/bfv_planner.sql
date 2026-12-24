--start_ignore
drop table if exists testbadsql;
drop table if exists bfv_planner_x;
drop table if exists bfv_planner_foo;
--end_ignore
CREATE TABLE testbadsql(id int);
CREATE TABLE bfv_planner_x(i integer);
CREATE TABLE bfv_planner_foo AS SELECT i as a, i+1 as b from generate_series(1,10)i;

--
-- Test unexpected internal error (execQual.c:4413) when using subquery+window function+union in 4.2.6.x
--

-- Q1
select * from
(SELECT  MIN(id) OVER () minid FROM testbadsql
UNION
SELECT  MIN(id) OVER () minid FROM testbadsql
) tmp
where tmp.minid=123;

-- Q2
select * from
(SELECT  MIN(id) OVER () minid FROM testbadsql
UNION
SELECT 1
) tmp
where tmp.minid=123;

-- Q3
select * from
(SELECT  MIN(id) OVER () minid FROM testbadsql) tmp
where tmp.minid=123;

-- Q4
SELECT * from (
  SELECT max(i) over () as w from bfv_planner_x Union Select 1 as w)
as bfv_planner_foo where w > 0;

--
-- Test query when using median function with count(*)
--

--start_ignore
drop table if exists testmedian;
--end_ignore
CREATE TABLE testmedian
(
  a character(2) NOT NULL,
  b character varying(8) NOT NULL,
  c character varying(8) NOT NULL,
  value1 double precision,
  value2 double precision
)
WITH (
  OIDS=FALSE
)
DISTRIBUTED BY (b,c);

insert into testmedian
select i, i, i, i, i
from  (select * from generate_series(1, 99) i ) a ;

-- Test with count()
select median(value1), count(*)
from  testmedian
where c ='55'
group by b, c, value2;

-- Test with varying ORDER-BY clause
select median(value1), count(*)
from  testmedian
where c ='25'
group by a, b, c, value2
order by c,b;

-- Test with varying ORDER-BY clause
select median(value1), count(*)
from  testmedian
where c ='55'
group by b,c,value1
order by b, c, value1;

-- Test with sum()
select median(value1), sum(value2)
from  testmedian
where c ='55'
group by b, c, value2;

-- Test with min()
select median(value1), min(c)
from  testmedian
where c ='55'
group by b, c, value2;

-- Test with varying GROUP-BY clause
select median(value1), count(*)
from  testmedian
where c ='55'
group by b;

-- Test with varying GROUP-BY clause
select median(value1), count(*)
from  testmedian
where c ='55'
group by b,c;

-- Test with varying GROUP-BY clause
select median(value1), count(*)
from  testmedian
where c ='55'
group by c,b;

-- Test with varying GROUP-BY clause
select median(value1), count(*)
from  testmedian
where c ='55'
group by b,c,value1;

-- Test with varying ORDER-BY clause
select median(value1), count(*)
from  testmedian
where c ='25'
group by b, value1
order by b;

-- Test with varying ORDER-BY clause
select median(value1), count(*)
from  testmedian
where c ='25'
group by b, c, value2
order by b,c;


-- Test inheritance planning, when a SubPlan is duplicated for different
-- child tables.

create table r (a int) distributed by (a);
create table p (a int, b int) distributed by (a);
create table p2 (a int, b int) inherits (p) distributed by (b);

insert into r values (3);
insert into p select a, b from generate_series(1,3) a, generate_series(1,3) b;

delete from p where b = 1 or (b=2 and a in (select r.a from r));
select * from p;

delete from p where b = 1 or (b=2 and a in (select b from r));
select * from p;


-- Test planning of IS NOT FALSE. We used treat "(a = b) IS NOT FALSE" as
-- hash joinable, and create a plan with a hash join on "(a = b)". That
-- was wrong, because NULLs are treated differently.
create table booltest (b bool);
insert into booltest values ('t');
insert into booltest values (null);
select * from booltest a, booltest b where (a.b = b.b) is not false;

-- Lossy index qual, used as a partial index predicate, and same column is
-- used in FOR SHARE. Once upon a time, this happened to tickle a bug in the
-- planner at one point.
create table tstest (t tsvector);
create index i_tstest on tstest using gist (t) WHERE t @@ 'bar';
insert into tstest values ('foo');
insert into tstest values ('bar');

set enable_bitmapscan =off;
set enable_seqscan =off;
select * from tstest where t @@ 'bar' for share of tstest;


-- Stable (and volatile) functions need to be re-evaluated on every
-- execution of a prepared statement. There used to be a bug, where
-- they were evaluated once at planning time or at first execution,
-- and the same value was incorrectly reused on subsequent executions.
create function stabletestfunc() returns integer as $$
begin
  raise notice 'stabletestfunc executed';
  return 123;
end;
$$ language plpgsql stable;

create table stabletesttab (id integer);

insert into stabletesttab values (1);
insert into stabletesttab values (1000);

-- This might evaluate the function, for cost estimate purposes. That's
-- not of importance for this test.
prepare myprep as select * from stabletesttab where id < stabletestfunc();

-- Check that the stable function should be re-executed on every execution of the prepared statetement.
execute myprep;
execute myprep;
execute myprep;

-- Test that pl/pgsql simple expressions are not considered a
-- oneoffPlan.  We validate this by ensuring that a simple expression
-- involving a stable function is planned only once and the same plan
-- is re-executed for each tuple.  The NOTICE in the immutable
-- function allows us to detect when it is executed.  We assume that
-- the planner folds immutablefunc() into a const.
CREATE FUNCTION immutablefunc() RETURNS int2
LANGUAGE plpgsql IMMUTABLE STRICT AS
$$
BEGIN
	raise notice 'immutablefunc executed';
	return 42;
END
$$;
CREATE FUNCTION stablenow (dummy int2) RETURNS timestamp
LANGUAGE plpgsql STABLE STRICT AS
$fn$
BEGIN
	return now();
END
$fn$;

CREATE FUNCTION volatilefunc(a int) RETURNS int
LANGUAGE plpgsql VOLATILE STRICT AS
$fn$
DECLARE
  t timestamp;
BEGIN
	t := stablenow(immutablefunc());
	if date_part('month', t) > a then
		return 0;
	else
		return 1;
	end if;
END
$fn$;
CREATE TABLE oneoffplantest (a int) distributed by (a);
INSERT INTO oneoffplantest VALUES (0), (0), (0);

-- Plan for the following query should be cached such that the call to
-- immutablefun() is folded into a const.  Note that all the
-- statements within volatilefunc() are pl/pgsql simple expressions.
-- Their plans should NOT be classified as oneoffPlan and should be
-- cached.  So we expect the NOTICE to be printed only once,
-- regardless of the number of tuples in the table.
select volatilefunc(a) from oneoffplantest;

-- Test agg on top of join subquery on partition table with ORDER-BY clause
CREATE TABLE bfv_planner_t1 (a int, b int, c int) distributed by (c);
CREATE TABLE bfv_planner_t2 (f int,g int) DISTRIBUTED BY (f) PARTITION BY RANGE(g)
(
PARTITION "201612" START (1) END (10)
);
insert into bfv_planner_t1 values(1,2,3), (2,3,4), (3,4,5);
insert into bfv_planner_t2 values(3,1), (4,2), (5,2);

select count(*) from
(select a,b,c from bfv_planner_t1 order by c) T1
join
(select f,g from bfv_planner_t2) T2
on
T1.a=T2.g and T1.c=T2.f;


-- This produced a "could not find pathkey item to sort" error at one point.
-- The problem was that we stripped out column b from the SubqueryScan's
-- target list, as it's not needed in the final result, but we tried to
-- maintain the ordering (a,b) in the Gather Motion node, which would have
-- required column b to be present, at least as a junk column.
create table bfv_planner_t3 (a int4, b int4);
select a from (select * from bfv_planner_t3 order by a, b) as x limit 1;

-- Similar case, but when evaluating a window function rather than LIMIT
select first_value(a) over w, a
from (select * from bfv_planner_t3 order by a, b) as x
WINDOW w AS (order by a);

-- volatile general
-- General and segmentGeneral locus imply that if the corresponding
-- slice is executed in many different segments should provide the
-- same result data set. Thus, in some cases, General and segmentGeneral
-- can be treated like broadcast. But if the segmentGeneral and general
-- locus path contain volatile functions, they lose the property and
-- can only be treated as singleQE. The following cases are to check that
-- we correctly handle all these cases.

-- FIXME: for ORCA the following SQL does not consider this. We should
-- fix them when ORCA changes.
create table t_hashdist(a int, b int, c int) distributed by (a);

---- pushed down filter
explain (costs off)
select * from
(select a from generate_series(1, 10)a) x, t_hashdist
where x.a > random();

---- join qual
explain (costs off) select * from
t_hashdist,
(select a from generate_series(1, 1000) a) x,
(select a from generate_series(1, 1000) a) y
where x.a + y.a > random();

---- sublink & subquery
explain (costs off) select * from t_hashdist where a > All (select random() from generate_series(1, 10));
explain (costs off) select * from t_hashdist where a in (select random()::int from generate_series(1, 10));

-- subplan
explain (costs off, verbose) select * from
t_hashdist left join (select a from generate_series(1, 10) a) x on t_hashdist.a > any (select random() from generate_series(1, 10));

-- targetlist
explain (costs off) select * from t_hashdist cross join (select random () from generate_series(1, 10))x;
explain (costs off) select * from t_hashdist cross join (select a, sum(random()) from generate_series(1, 10) a group by a) x;
explain (costs off) select * from t_hashdist cross join (select random() as k, sum(a) from generate_series(1, 10) a group by k) x;
explain (costs off) select * from t_hashdist cross join (select a, count(1) as s from generate_series(1, 10) a group by a having count(1) > random() order by a) x ;

-- limit
explain (costs off) select * from t_hashdist cross join (select * from generate_series(1, 10) limit random()) x;

-- CTAS on general locus into replicated table
create temp SEQUENCE test_seq;
explain (costs off) create table t_rep as select nextval('test_seq') from (select generate_series(1, 10)) t1 distributed replicated;
create table t_rep1 as select nextval('test_seq') from (select generate_series(1, 10)) t1 distributed replicated;
select count(*) from gp_dist_random('t_rep1');
select count(distinct nextval) from gp_dist_random('t_rep1');
drop table t_rep1;

-- CTAS on general locus into replicated table with HAVING
explain (costs off) create table t_rep as select i from generate_series(5, 15) as i group by i having i < nextval('test_seq') distributed replicated;
create table t_rep2 as select i from generate_series(5, 15) as i group by i having i < nextval('test_seq') distributed replicated;
select count(*) from gp_dist_random('t_rep2');
select count(distinct i) from gp_dist_random('t_rep2');
drop table t_rep2;

-- CTAS on general locus into replicated table with GROUP BY
explain (costs off) create table t_rep as select i > nextval('test_seq') from generate_series(5, 15) as i group by i > nextval('test_seq') distributed replicated;
create table t_rep3 as select i > nextval('test_seq') as a from generate_series(5, 15) as i group by i > nextval('test_seq') distributed replicated;
select count(*) from gp_dist_random('t_rep3');
select count(distinct a) from gp_dist_random('t_rep3');
drop table t_rep3;

-- CTAS on replicated table into replicated table
create table rep_tbl as select t1 from generate_series(1, 10) t1 distributed replicated;
explain (costs off) create table t_rep as select nextval('test_seq') from rep_tbl distributed replicated;
create table t_rep4 as select nextval('test_seq') from rep_tbl distributed replicated;
select count(*) from gp_dist_random('t_rep4');
select count(distinct nextval) from gp_dist_random('t_rep4');
drop table rep_tbl, t_rep4;

create table t_issue_1218_random(id int) distributed randomly;
create table t_issue_1218_replicated as select random() from t_issue_1218_random distributed replicated;

--
-- Test append different numsegments tables work well
-- See Github issue: https://github.com/greenplum-db/gpdb/issues/12146
--
create table t1_12146 (a int, b int) distributed by (a);
create table t2_12146 (a int, b int) distributed by (a);
create table t3_12146 (a int, b int) distributed by (a);
create table t4_12146 (a int, b int) distributed by (a);

-- make t1_12146 and t2_12146 to partially-distributed
set allow_system_table_mods = on;
update gp_distribution_policy set numsegments = 2
where localoid in ('t1_12146'::regclass::oid, 't2_12146'::regclass::oid);

insert into t1_12146 select i,i from generate_series(1, 10000)i;
insert into t2_12146 select i,i from generate_series(1, 10000)i;
insert into t3_12146 select i,i from generate_series(1, 10)i;
insert into t4_12146 select i,i from generate_series(1, 10)i;

-- now set t1_12146 and t2_12146 randomly distributed;
update gp_distribution_policy
set distkey = '', distclass = ''
where localoid in ('t1_12146'::regclass::oid, 't2_12146'::regclass::oid);

analyze t1_12146;
analyze t2_12146;
analyze t3_12146;
analyze t4_12146;

explain select count(*)
from
(
  (
  -- t1 left join t3 to build broadcast t3 plan
  -- so that the join's locus is t1's locus:
  -- strewn on 2segs
  select
  *
  from t1_12146 left join t3_12146 on t1_12146.b = t3_12146.b
  )
  union all
  (
  -- t2 left join t4 to build broadcast t4 plan
  -- so that the join's locus is t2's locus:
  -- strewn on 2segs
  select
  *
  from t2_12146 left join t4_12146 on t2_12146.b = t4_12146.b
  ) -- the first subplan's locus is not the same
    -- because strewn locus always not the same
  union all
  (
  -- this will be a full to full redist
  select
  *
  from t3_12146 join t4_12146 on t3_12146.b = t4_12146.a
  )
) x;

select count(*)
from
(
  (
  -- t1 left join t3 to build broadcast t3 plan
  -- so that the join's locus is t1's locus:
  -- strewn on 2segs
  select
  *
  from t1_12146 left join t3_12146 on t1_12146.b = t3_12146.b
  )
  union all
  (
  -- t2 left join t4 to build broadcast t4 plan
  -- so that the join's locus is t2's locus:
  -- strewn on 2segs
  select
  *
  from t2_12146 left join t4_12146 on t2_12146.b = t4_12146.b
  ) -- the first subplan's locus is not the same
    -- because strewn locus always not the same
  union all
  (
  -- this will be a full to full redist
  select
  *
  from t3_12146 join t4_12146 on t3_12146.b = t4_12146.a
  )
) x;

drop table t1_12146;
drop table t2_12146;
drop table t3_12146;
drop table t4_12146;

reset allow_system_table_mods;

--
-- test https://github.com/apache/cloudberry/issues/593
--
CREATE TABLE t0_issue_593(c0 bigserial PRIMARY KEY) USING heap WITH (autovacuum_vacuum_threshold=1468046284, autovacuum_analyze_threshold=1889118206, autovacuum_vacuum_cost_delay=9, fillfactor=25, autovacuum_freeze_max_age=1860760049, autovacuum_enabled=0, autovacuum_freeze_min_age=402702412, autovacuum_vacuum_cost_limit=2500);
CREATE TABLE IF NOT EXISTS t1_issue_593(LIKE t0_issue_593);
CREATE TABLE IF NOT EXISTS t2_issue_593(LIKE t0_issue_593 INCLUDING INDEXES);
CREATE UNLOGGED TABLE IF NOT EXISTS t3_issue_593(LIKE t2_issue_593);
CREATE TEMPORARY TABLE IF NOT EXISTS t4_issue_593(LIKE t3_issue_593);
SELECT '100.147.127.36' FROM t1_issue_593, ONLY t2_issue_593, t4_issue_593*
  CROSS JOIN t0_issue_593* CROSS JOIN ONLY t3_issue_593 GROUP BY pg_jit_available()
    HAVING inet_same_family('148.199.107.23', '214.26.36.61') UNION ALL
  SELECT '100.147.127.36' FROM t1_issue_593*, ONLY t2_issue_593, t4_issue_593*
  CROSS JOIN t0_issue_593* CROSS JOIN ONLY t3_issue_593 GROUP BY pg_jit_available()
    HAVING NOT (inet_same_family('148.199.107.23', '214.26.36.61')) UNION ALL
  SELECT '100.147.127.36' FROM t1_issue_593*, ONLY t2_issue_593, t4_issue_593*
  CROSS JOIN t0_issue_593 CROSS JOIN ONLY t3_issue_593 GROUP BY pg_jit_available()
    HAVING (inet_same_family('148.199.107.23', '214.26.36.61')) ISNULL;

drop table t0_issue_593;
drop table t1_issue_593;
drop table t2_issue_593;
drop table t3_issue_593;
drop table t4_issue_593;

--
-- test https://github.com/apache/cloudberry/issues/1950
-- A pushed-down OR of an outer-side IS NOT NULL and a range condition on the
-- nullable side yielded a join selectivity slightly above 1.0 and tripped an
-- assertion in adjust_selectivity_for_nulltest().
--
CREATE TABLE t1_issue_1950(c0 inet) DISTRIBUTED BY (c0);
CREATE TABLE t2_issue_1950(c0 inet) DISTRIBUTED BY (c0);
INSERT INTO t2_issue_1950 VALUES ('88.147.138.141'), ('76.163.212.11'), ('214.10.65.144');
ANALYZE t1_issue_1950, t2_issue_1950;
SELECT COUNT(*) FROM ONLY t1_issue_1950 LEFT OUTER JOIN t2_issue_1950 ON true
WHERE (t1_issue_1950.c0 IS NOT NULL)
   OR (t2_issue_1950.c0 BETWEEN SYMMETRIC '75.175.243.19' AND '230.9.216.68');

drop table t1_issue_1950;
drop table t2_issue_1950;

-- Result of query with subquery which contains window function must be correct
-- start_ignore
DROP TABLE IF EXISTS t1_issue_2047, t2_issue_2047, t_out, t_in;
-- end_ignore
CREATE TEMP TABLE t1_issue_2047 AS SELECT 4 a, 1 b DISTRIBUTED BY (a);
CREATE TEMP TABLE t2_issue_2047 AS SELECT v.a FROM (VALUES (1), (1), (2)) AS v(a) DISTRIBUTED BY (a);
ANALYZE t1_issue_2047, t2_issue_2047;

SELECT * FROM t1_issue_2047
WHERE t1_issue_2047.a > (
   SELECT SUM(t2_issue_2047.a) + COUNT(*) OVER ()
   FROM t2_issue_2047
   WHERE t2_issue_2047.a = t1_issue_2047.b);


CREATE TEMP TABLE t_out AS SELECT 1 a, 2 b DISTRIBUTED BY (b);
CREATE TEMP TABLE t_in AS SELECT v.a FROM (VALUES (1),(1),(2)) v(a) DISTRIBUTED BY (a);
ANALYZE t_out, t_in;

-- Orca should be able to plan the following queries
SET optimizer_trace_fallback = on;

SELECT * FROM t_out
WHERE t_out.b IN (SELECT count(*) OVER () FROM t_in WHERE t_in.a = t_out.a);

SELECT * FROM t_out
WHERE t_out.b IN (SELECT count(*) OVER () FROM t_in WHERE t_in.a = t_out.a)
   OR t_out.a = 5;

SELECT t_out.b IN (SELECT count(*) OVER () FROM t_in WHERE t_in.a = t_out.a)
FROM t_out;

SELECT * FROM t_out
WHERE EXISTS (SELECT 1 FROM (SELECT count(*) OVER () c FROM t_in
                             WHERE t_in.a = t_out.a) s
              WHERE s.c = t_out.b);

SELECT * FROM t_out
WHERE NOT EXISTS (SELECT 1 FROM (SELECT count(*) OVER () c FROM t_in
                                 WHERE t_in.a = t_out.a) s
                  WHERE s.c = t_out.b);

SELECT * FROM t_out
WHERE t_out.b = (SELECT max(c) FROM (SELECT count(*) OVER () c FROM t_in
                                     WHERE t_in.a = t_out.a) s);

SELECT (SELECT max(c) FROM (SELECT count(*) OVER () c FROM t_in
                            WHERE t_in.a = t_out.a) s)
FROM t_out;

RESET optimizer_trace_fallback;


--Split Update should be used when partition key is updated and expand is in progress
--start_ignore
create extension if not exists gp_debug_numsegments;
drop table if exists t_part, t_part_expr, t_part_attach, t;
--end_ignore
select gp_debug_set_create_table_default_numsegments(2);

create table t_part (a int, b int, c int, d int)
distributed by (a)
partition by range (b)
subpartition by list (c)
subpartition template (
    subpartition sp1 values (1),
    subpartition sp2 values (2)
)
(start (0) end (20) every (10));

insert into t_part select i, 5, 1, 1 from generate_series(1, 20) i;
alter table t_part expand partition prepare;

alter table t_part_1_prt_2_2_prt_sp2 set with (REORGANIZE = TRUE) distributed by (a);

explain (costs off) update t_part set b = 15, c = 2;
explain (costs off) update t_part set b = 15;
explain (costs off) update t_part set c = 2;
explain (costs off) update t_part set d = 2;
update t_part set b = 15, c = 2;

-- Expression-based partition key
create table t_part_expr (a int, b int, c int)
distributed by (a)
partition by range ((b + 1));

create table t_part_expr_p1 partition of t_part_expr for values from (0) to (10);
create table t_part_expr_p2 partition of t_part_expr for values from (10) to (20);

insert into t_part_expr select i, 5, 1 from generate_series(1, 20) i;
alter table t_part_expr expand partition prepare;
alter table t_part_expr_p2 set with (REORGANIZE = TRUE) distributed by (a);

explain (costs off) update t_part_expr set c = 2;
explain (costs off) update t_part_expr set b = 15;
update t_part_expr set b = 15;

-- Subpartition with different physical column order after ATTACH PARTITION
create table t_part_attach (a int, b int, c int, d int)
distributed by (a)
partition by range (b);

create table t_part_attach_p1 partition of t_part_attach for values from (0) to (10);

create table t_part_attach_p2 (d int, c int, b int, a int)
distributed by (a)
partition by list (c);

create table t_part_attach_p2_sp1 partition of t_part_attach_p2 for values in (1);
create table t_part_attach_p2_sp2 partition of t_part_attach_p2 for values in (2);
alter table t_part_attach attach partition t_part_attach_p2 for values from (10) to (20);

insert into t_part_attach select i, 15, 1, 1 from generate_series(1, 20) i;
alter table t_part_attach expand partition prepare;
alter table t_part_attach_p2_sp2 set with (REORGANIZE = TRUE) distributed by (a);

explain (costs off) update t_part_attach set c = 2;
explain (costs off) update t_part_attach set d = 2;
update t_part_attach set c = 2;

select gp_debug_set_create_table_default_numsegments(3);

create table t as select generate_series(1, 20) a distributed by (a);
select count(*) from t_part_1_prt_2_2_prt_sp2 join t using (a);
select count(*) from t_part_expr_p2 join t using (a);
select count(*) from t_part_attach_p2_sp2 join t using (a);

--cleanup
select gp_debug_reset_create_table_default_numsegments();
drop extension gp_debug_numsegments;
drop table t_part, t_part_expr, t_part_attach, t;

--Check that we cannot use Split Update when child tables exist, but we can otherwise
--start_ignore
drop table if exists parent_inh, child_inh;
--end_ignore

create table parent_inh(a int, b int) distributed by (a);
create table child_inh() inherits (parent_inh);
update parent_inh set a = a + 1;
drop table child_inh;
update parent_inh set a = a + 1;

--cleanup
drop table parent_inh;


-- start_ignore
drop table if exists bfv_planner_x;
drop table if exists testbadsql;
drop table if exists bfv_planner_foo;
drop table if exists testmedian;
drop table if exists bfv_planner_t1;
drop table if exists bfv_planner_t2;
-- end_ignore
