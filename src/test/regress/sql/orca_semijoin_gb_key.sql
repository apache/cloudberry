--
-- Test ORCA's semi join to inner join under GbAgg transform when the
-- outer key contains columns that the query does not reference.
--
-- The transform groups on a key of the outer side to remove duplicates.
-- Key columns not referenced by the query are pruned when the scan's
-- table descriptor is built, so a key that is required by the plan but
-- pruned from the scan made the DXL translation fail.
--

-- Force ORCA and make fallback visible
SET optimizer TO on;
SET optimizer_trace_fallback TO on;

CREATE SCHEMA orca_semijoin_gb_key;
SET search_path = orca_semijoin_gb_key;

-- key2 and key3 are only part of the primary key, never referenced below
CREATE TABLE outer_part (key1 int, key2 int, key3 int, col2 text, val int)
  DISTRIBUTED BY (key1)
  PARTITION BY RANGE (key1) (START (1) END (2001) EVERY (500));
ALTER TABLE outer_part ADD CONSTRAINT outer_part_pkey PRIMARY KEY (key1, key2, key3);

CREATE TABLE inner_range (col1 text, start_key int, end_key int) DISTRIBUTED BY (col1);
CREATE INDEX inner_range_idx ON inner_range (col1);

INSERT INTO outer_part SELECT i, i, i, 'val1', i FROM generate_series(1, 2000) i;
-- overlapping ranges: one outer row can match several inner rows
INSERT INTO inner_range VALUES ('003', 1, 500), ('003', 100, 800), ('003', 1, 1500), ('004', 1, 2000);
ANALYZE outer_part;
ANALYZE inner_range;

-- Make sure the transform is chosen, not a native semi join or a subplan
SELECT disable_xform('CXformLeftSemiJoin2NLJoin');
SELECT disable_xform('CXformLeftSemiJoin2HashJoin');
SELECT disable_xform('CXformImplementLeftSemiCorrelatedApply');

EXPLAIN (COSTS OFF)
SELECT count(a.val), sum(a.val) FROM outer_part a
WHERE a.col2 = 'val1'
  AND EXISTS (SELECT 1 FROM inner_range b
              WHERE b.col1 = '003' AND a.key1 >= b.start_key AND a.key1 < b.end_key);

SELECT count(a.val), sum(a.val) FROM outer_part a
WHERE a.col2 = 'val1'
  AND EXISTS (SELECT 1 FROM inner_range b
              WHERE b.col1 = '003' AND a.key1 >= b.start_key AND a.key1 < b.end_key);

SELECT enable_xform('CXformLeftSemiJoin2NLJoin');
SELECT enable_xform('CXformLeftSemiJoin2HashJoin');
SELECT enable_xform('CXformImplementLeftSemiCorrelatedApply');

-- Compare with the Postgres planner
SET optimizer TO off;
SELECT count(a.val), sum(a.val) FROM outer_part a
WHERE a.col2 = 'val1'
  AND EXISTS (SELECT 1 FROM inner_range b
              WHERE b.col1 = '003' AND a.key1 >= b.start_key AND a.key1 < b.end_key);

RESET optimizer;
RESET optimizer_trace_fallback;
DROP SCHEMA orca_semijoin_gb_key CASCADE;
