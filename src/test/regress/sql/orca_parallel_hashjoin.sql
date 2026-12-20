--
-- ORCA Parallel Hash Join
--
-- ORCA can implement inner and left outer joins as a parallel-aware hash
-- join whose workers share one hash table. The alternative is gated by
-- optimizer_enable_parallel_hashjoin, and like every other hash join also
-- by optimizer_enable_hashjoin.
--
-- All GUCs are set locally in this file; the plans must stay stable with
-- 3 segments and max_parallel_workers_per_gather = 2.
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
