--
-- Column pruning of CTEs created by ORCA transformations.
--
-- Some xforms (full join expansion, MDQA to join, ...) build CTEs during
-- optimization, after CTranslatorDXLToExpr::PruneCTEs has run. Such a producer
-- used to have no used mask, so its shared scan emitted every column while
-- each consumer kept only the columns it referenced. ShareInputScan does not
-- project, so a consumer whose kept columns were not a prefix of the producer's
-- read them from the wrong positions: system columns (gp_segment_id, tableoid,
-- ...) and computed columns came back wrong, and a join condition on them
-- returned wrong rows. See CXformUtils::PexprAddCTEProducer and
-- CPhysicalCTEConsumer. These queries must return the same results under both
-- optimizers.
--
create schema cte_prune_xform;
set search_path = cte_prune_xform;
set optimizer_trace_fallback = on;

create table wa (a int, x int, y text) distributed by (a);
create table wb (b int, z int, w text) distributed by (b);
insert into wa select i, i, 'x' || i from generate_series(-1, 1) i;
insert into wb select i, i, 'y' || i from generate_series(-1, 2) i;
analyze wa;
analyze wb;

-- Force the full join expansion: LOJ UNION ALL LASJ over two CTEs.
set optimizer_expand_fulljoin = on;
select disable_xform('CXformFullOuterJoin2HashJoin');
select disable_xform('CXformImplementFullOuterMergeJoin');

-- The shared scan of wa must emit only a and gp_segment_id, and the consumers
-- must expose exactly those columns.
explain (verbose, costs off)
select a, b, wa.gp_segment_id from wa full join wb on a = b order by 1, 2;

-- System columns through a partially used consumer.
select a, b, wa.gp_segment_id from wa full join wb on a = b order by 1, 2;
select a, b, wa.tableoid::regclass from wa full join wb on a = b order by 1, 2;
select a, b, wa.gp_segment_id, wa.ctid from wa full join wb on a = b order by 1, 2;
select a, b, wb.ctid from wa full join wb on a = b order by 1, 2;

-- System columns in the join condition: wrong rows, not only wrong values.
select a, b, wa.gp_segment_id, wb.tableoid::regclass
from wa full join wb on a = b and wa.gp_segment_id = wb.gp_segment_id
order by 1, 2;

-- A computed column behind system columns.
select s1.a, s1.k, s1.seg, s2.b
from (select a, a * 2 as k, y, gp_segment_id as seg from wa) s1
full join (select b, w from wb) s2 on s1.a = s2.b
order by 1, 4;

-- No column of either side is referenced: the producers must not be pruned
-- to zero columns, otherwise ORCA finds no plan.
select count(*) from wa full join wb on true;

-- Full join expansion over consumers of a pruned SQL CTE: the expansion's
-- producer must not require the columns the inner CTE already pruned.
set optimizer_cte_inlining = off;
with c as (select a, x, y, gp_segment_id as g from wa)
select s.a, s.g, b
from (select c1.a, c1.g from c c1 join c c2 on c1.a = c2.a) s
full join wb on s.a = b
order by 1, 3;
reset optimizer_cte_inlining;

select enable_xform('CXformFullOuterJoin2HashJoin');
select enable_xform('CXformImplementFullOuterMergeJoin');
reset optimizer_expand_fulljoin;

-- MDQA to join over a CTE, with system columns.
set optimizer_enable_multiple_distinct_aggs = on;
select gp_segment_id, count(distinct a), count(distinct x)
from wa group by gp_segment_id order by 1;
select count(distinct ctid), count(distinct gp_segment_id),
       count(distinct tableoid)
from wa;
reset optimizer_enable_multiple_distinct_aggs;

reset optimizer_trace_fallback;
drop schema cte_prune_xform cascade;
