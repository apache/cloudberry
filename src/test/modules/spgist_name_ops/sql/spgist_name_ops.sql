-- start_matchsubs
-- m/Gather Motion [0-9]+:1  \(slice[0-9]+; segments: [0-9]+\)/
-- s/Gather Motion [0-9]+:1  \(slice[0-9]+; segments: [0-9]+\)/Gather Motion N:1/
-- end_matchsubs

SET optimizer = off;
create extension spgist_name_ops;

select opcname, amvalidate(opc.oid)
from pg_opclass opc join pg_am am on am.oid = opcmethod
where amname = 'spgist' and opcname = 'name_ops';

-- warning expected here
select opcname, amvalidate(opc.oid)
from pg_opclass opc join pg_am am on am.oid = opcmethod
where amname = 'spgist' and opcname = 'name_ops_old';

create table t(f1 name, f2 integer, f3 text) distributed by (f1);
create index on t using spgist(f1) include(f2, f3);
\d+ t_f1_f2_f3_idx

insert into t select
  'name-' || lpad(i::text, 4, '0'),
  case when i % 2 = 0 then i else null end,
  'payload-' || i
from generate_series(1, 1000) as g(i);
vacuum analyze t;

explain (costs off)
select * from t
  where f1 > 'name-0050' and f1 < 'name-0054'
  order by 1;
select * from t
  where f1 > 'name-0050' and f1 < 'name-0054'
  order by 1;

-- Verify clean failure when INCLUDE'd columns result in overlength tuple
-- The error message details are platform-dependent, so show only SQLSTATE
\set VERBOSITY sqlstate
insert into t
select 'overlength', 42, repeat('x', 2 * current_setting('block_size')::int);
\set VERBOSITY default

drop index t_f1_f2_f3_idx;

create index on t using spgist(f1 name_ops_old) include(f2, f3);
\d+ t_f1_f2_f3_idx

explain (costs off)
select * from t
  where f1 > 'name-0050' and f1 < 'name-0054'
  order by 1;
select * from t
  where f1 > 'name-0050' and f1 < 'name-0054'
  order by 1;

\set VERBOSITY sqlstate
insert into t
select 'overlength', 42, repeat('x', 2 * current_setting('block_size')::int);
\set VERBOSITY default
