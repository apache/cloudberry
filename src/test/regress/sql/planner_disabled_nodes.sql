--
-- A path that uses a disabled node type (enable_nestloop = off and so on)
-- counts it in disabled_nodes, and add_path compares that count before
-- cost.  So a plan without a nested loop always wins over one with a
-- nested loop, and when every plan needs one, the costs of the plans are
-- still compared as they are, instead of being swamped by disable_cost.
--
-- This only tests the Postgres planner.
set optimizer = off;

create schema planner_disabled_nodes;
set search_path = planner_disabled_nodes;

--
-- The join of nl_mth and nl_today can only be a nested loop.  With
-- disable_cost, the 1e10 on every path above it swamped the real
-- differences between them in the fuzzy cost comparisons, and it was
-- decided by chance which side of the hash join nl_pt went on.  On the inner
-- side, no Partition Selector could prune it.
--
create table nl_today(today text) distributed randomly;
create table nl_mth(ym text, end_dt date) distributed randomly;
create table nl_pt(base_dt date, acnt int) distributed by (acnt)
  partition by range (base_dt);
do $$
begin
  for i in 0..25 loop
    execute format('create table nl_pt_%s partition of nl_pt for values from (%L) to (%L)',
                   i, date '2025-01-06' + i * 28, date '2025-01-06' + (i + 1) * 28);
  end loop;
end $$;

insert into nl_today values ('20261202');
insert into nl_mth
  select to_char(m, 'YYYYMM'), (m + interval '1 month' - interval '1 day')::date
  from generate_series(date '2025-01-01', date '2026-12-01', interval '1 month') m;
insert into nl_pt
  select d, i
  from generate_series(date '2025-01-06', date '2026-12-27', interval '1 day') d,
       generate_series(1, 100) i;
analyze nl_today;
analyze nl_mth;
analyze nl_pt;

set enable_nestloop = off;

-- nl_pt should be on the outer side of the hash join, pruned by a
-- Partition Selector.
explain (costs off)
select count(*)
from (select m.end_dt from nl_mth m where m.ym between '202602' and '202608'
      union all
      select m.end_dt from nl_mth m, nl_today t where m.ym >= substr(t.today, 1, 4)) s
join nl_pt on nl_pt.base_dt = s.end_dt;

select count(*)
from (select m.end_dt from nl_mth m where m.ym between '202602' and '202608'
      union all
      select m.end_dt from nl_mth m, nl_today t where m.ym >= substr(t.today, 1, 4)) s
join nl_pt on nl_pt.base_dt = s.end_dt;

-- A join with a hashable clause isn't done as a nested loop.
explain (costs off)
select count(*) from nl_mth m join nl_pt on nl_pt.base_dt = m.end_dt;

--
-- a and b can only be joined by a nested loop, but each of them can be hash
-- joined to c.  The nested loop between a and b must not be chosen when
-- (a hash c) hash b avoids it: the a-b clause is then checked as a join
-- filter of the upper hash join.
--
create table abc_a(id int, v int) distributed by (id);
create table abc_b(id int, v int) distributed by (id);
create table abc_c(a_id int, b_id int, x int) distributed by (x);
insert into abc_a select i, i from generate_series(1, 3) i;
insert into abc_b select i, i from generate_series(1, 3) i;
insert into abc_c select i % 3 + 1, i % 3 + 1, i from generate_series(1, 10000) i;
analyze abc_a;
analyze abc_b;
analyze abc_c;

explain (costs off)
select count(*)
from abc_a a join abc_b b on a.v <= b.v
     join abc_c c on c.a_id = a.id and c.b_id = b.id;

select count(*)
from abc_a a join abc_b b on a.v <= b.v
     join abc_c c on c.a_id = a.id and c.b_id = b.id;

-- Same with no clause at all between a and b.
explain (costs off)
select count(*)
from abc_a a, abc_b b, abc_c c
where c.a_id = a.id and c.b_id = b.id;

-- When nothing but a nested loop can do the join, it is still used.
explain (costs off)
select count(*) from abc_a a join abc_b b on a.v < b.v;

select count(*) from abc_a a join abc_b b on a.v < b.v;

reset enable_nestloop;
reset search_path;
drop schema planner_disabled_nodes cascade;
reset optimizer;
