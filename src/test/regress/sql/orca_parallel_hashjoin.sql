--
-- ORCA Parallel Hash Join
--
-- ORCA can implement inner and left outer joins as a parallel-aware hash
-- join whose workers share one hash table. The alternative is gated by
-- optimizer_enable_parallel_hashjoin, and like every other hash join also
-- by optimizer_enable_hashjoin, optimizer_penalize_skew and
-- optimizer_discard_redistribute_hashjoin.
--
-- All GUCs are set locally in this file; the plans must stay stable with
-- 3 segments and max_parallel_workers_per_gather = 2 (4 where set).
--
create schema orca_parallel_hashjoin;
set search_path = orca_parallel_hashjoin, public;
set optimizer = on;
set optimizer_trace_fallback = on;

create table phj_small (a int, b int)
with (parallel_workers = 2) distributed by (a);
create table phj_large (c int, d int)
with (parallel_workers = 2) distributed by (c);
insert into phj_small select i, i + 1 from generate_series(1, 1000) i;
insert into phj_large select i, i + 2 from generate_series(1, 20000) i;
analyze phj_small;
analyze phj_large;

-- join key with only two values
create table phj_skew_outer (id int, k int)
with (parallel_workers = 2) distributed by (id);
create table phj_skew_inner (id int, k int)
with (parallel_workers = 2) distributed by (id);
insert into phj_skew_outer select i, i % 2 from generate_series(1, 20000) i;
insert into phj_skew_inner select i, i % 2 from generate_series(1, 1000) i;
analyze phj_skew_outer;
analyze phj_skew_inner;

set enable_parallel = on;
set max_parallel_workers_per_gather = 2;
set parallel_setup_cost = 0;
set min_parallel_table_scan_size = 0;
set min_parallel_index_scan_size = 0;
set optimizer_enable_parallel_hashjoin = on;

--
-- both GUCs on: parallel inner and left outer hash joins
--
explain (costs off)
select count(*) from phj_large l join phj_small s on l.c = s.a;
select count(*) from phj_large l join phj_small s on l.c = s.a;
explain (costs off)
select count(*), count(s.b) from phj_large l left join phj_small s on l.c = s.a;
select count(*), count(s.b) from phj_large l left join phj_small s on l.c = s.a;

--
-- optimizer_enable_hashjoin = off disables the parallel hash joins too
--
set optimizer_enable_hashjoin = off;
explain (costs off)
select count(*) from phj_large l join phj_small s on l.c = s.a;
select count(*) from phj_large l join phj_small s on l.c = s.a;
explain (costs off)
select count(*), count(s.b) from phj_large l left join phj_small s on l.c = s.a;
select count(*), count(s.b) from phj_large l left join phj_small s on l.c = s.a;
reset optimizer_enable_hashjoin;

--
-- like the serial hash join, a parallel hash join penalizes a redistribute
-- child that is skewed on the join key, and is discarded with a redistribute
-- child when optimizer_discard_redistribute_hashjoin is on; either way the
-- inner side is broadcast instead
--
set optimizer_penalize_skew = off;
explain (costs off)
select count(*) from phj_skew_outer o join phj_skew_inner i on o.k = i.k;
set optimizer_penalize_skew = on;
explain (costs off)
select count(*) from phj_skew_outer o join phj_skew_inner i on o.k = i.k;
select count(*) from phj_skew_outer o join phj_skew_inner i on o.k = i.k;
set optimizer_penalize_skew = off;
set optimizer_discard_redistribute_hashjoin = on;
explain (costs off)
select count(*) from phj_skew_outer o join phj_skew_inner i on o.k = i.k;
select count(*) from phj_skew_outer o join phj_skew_inner i on o.k = i.k;
reset optimizer_discard_redistribute_hashjoin;
reset optimizer_penalize_skew;

--
-- a parallel scan never uses more than max_parallel_workers_per_gather
-- workers per segment, even if the table's parallel_workers asks for more
--
create table phj_w4 (a int, b int)
with (parallel_workers = 4) distributed by (a);
insert into phj_w4 select i, i from generate_series(1, 1000) i;
analyze phj_w4;
explain (costs off)
select count(*) from phj_w4;
select count(*) from phj_w4;
explain (costs off)
select count(*) from phj_large l join phj_w4 w on l.c = w.a;
select count(*) from phj_large l join phj_w4 w on l.c = w.a;

--
-- a parallel hash join is costed with the workers of its own slice, not with
-- the workers of the scan below a motion on the probe side: the hash table is
-- built on phj_w4, which is distributed on the join key, and only phj_w2 is
-- moved, although it is scanned by fewer workers
--
create table phj_w2 (c int, d int)
with (parallel_workers = 2) distributed by (d);
insert into phj_w2 select i % 1000, i from generate_series(1, 10000) i;
analyze phj_w2;
set max_parallel_workers_per_gather = 4;
explain (costs off)
select count(*) from phj_w4 join phj_w2 on phj_w4.a = phj_w2.c;
select count(*) from phj_w4 join phj_w2 on phj_w4.a = phj_w2.c;
set max_parallel_workers_per_gather = 2;

--
-- optimizer_enable_motion_redistribute = off also disables the random motion
-- that matches a probe side scanned by 4 workers to a join of 2 workers
--
create table phj_w4d (c int, d int)
with (parallel_workers = 4) distributed by (d);
insert into phj_w4d select i, i + 1 from generate_series(1, 100000) i;
analyze phj_w4d;
set max_parallel_workers_per_gather = 4;
set optimizer_enable_nljoin = off;
set optimizer_enable_motion_hash_distribute_workers = off;
explain (costs off)
select count(*) from phj_w4d w join phj_small s on w.c = s.a;
set optimizer_enable_motion_redistribute = off;
explain (costs off)
select count(*) from phj_w4d w join phj_small s on w.c = s.a;
select count(*) from phj_w4d w join phj_small s on w.c = s.a;
reset optimizer_enable_motion_redistribute;
reset optimizer_enable_motion_hash_distribute_workers;
reset optimizer_enable_nljoin;
set max_parallel_workers_per_gather = 2;

--
-- the shared hash table is sized from the estimated rows of all workers: a
-- build side that does not fit in memory starts with more than one batch
--
create function phj_original_batches(query text) returns int
language plpgsql as
$$
declare
  ln text;
begin
  for ln in execute 'explain (analyze, costs off, timing off, summary off) ' || query
  loop
    if ln ~ 'Batches: ' then
      return coalesce(substring(ln from 'Batches: \d+ \(originally (\d+)\)'),
                      substring(ln from 'Batches: (\d+)'))::int;
    end if;
  end loop;
  return null;
end;
$$;
create table phj_build (a int, b int)
with (parallel_workers = 2) distributed by (a);
insert into phj_build select i, i from generate_series(1, 200000) i;
analyze phj_build;
create table phj_probe (c int, d int)
with (parallel_workers = 2) distributed by (c);
insert into phj_probe select i, i from generate_series(1, 400000) i;
analyze phj_probe;
set statement_mem = '1MB';
explain (costs off)
select count(*) from phj_probe p join phj_build b on p.c = b.a;
-- the function call itself is not supported by ORCA, the query inside it is
set optimizer_trace_fallback = off;
select phj_original_batches(
  'select count(*) from phj_probe p join phj_build b on p.c = b.a') > 1
  as starts_multibatch;
set optimizer_trace_fallback = on;
select count(*) from phj_probe p join phj_build b on p.c = b.a;
reset statement_mem;

--
-- optimizer_enable_parallel_hashjoin = off leaves the serial hash joins
--
set optimizer_enable_parallel_hashjoin = off;
explain (costs off)
select count(*) from phj_large l join phj_small s on l.c = s.a;
select count(*) from phj_large l join phj_small s on l.c = s.a;
explain (costs off)
select count(*), count(s.b) from phj_large l left join phj_small s on l.c = s.a;
select count(*), count(s.b) from phj_large l left join phj_small s on l.c = s.a;

reset optimizer_enable_parallel_hashjoin;
reset min_parallel_index_scan_size;
reset min_parallel_table_scan_size;
reset parallel_setup_cost;
reset max_parallel_workers_per_gather;
reset enable_parallel;
reset optimizer_trace_fallback;
reset optimizer;

-- start_ignore
drop schema orca_parallel_hashjoin cascade;
-- end_ignore
