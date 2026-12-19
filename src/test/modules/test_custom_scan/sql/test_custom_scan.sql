--
-- Plan nodes kept in a custom scan's custom_plans.
--
-- test_custom_scan wraps every Motion, Agg and SeqScan node in a
-- pass-through CustomScan.  The QEs need the module before they read the
-- plan, so load it in every new session of this database.
--
DO $$
BEGIN
  EXECUTE format('ALTER DATABASE %I SET session_preload_libraries = %L',
                 current_database(), 'test_custom_scan');
END
$$;
\c

SET optimizer = off;

CREATE TABLE tcs_t (a int, b int) DISTRIBUTED BY (a);
INSERT INTO tcs_t SELECT i, i % 10 FROM generate_series(1, 100000) i;
CREATE TABLE tcs_r (a int, b int) DISTRIBUTED REPLICATED;
INSERT INTO tcs_r SELECT i, i FROM generate_series(1, 20) i;
ANALYZE tcs_t;
ANALYZE tcs_r;

-- Keep only the node lines of EXPLAIN ANALYZE, without numbers.
CREATE FUNCTION tcs_explain(query text) RETURNS SETOF text
LANGUAGE plpgsql AS $$
DECLARE
  ln text;
BEGIN
  FOR ln IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) ' || query
  LOOP
    IF ln ~ '(Custom Scan|Motion|Aggregate|Seq Scan)' THEN
      ln := regexp_replace(ln, 'rows=\d+', 'rows=N');
      ln := regexp_replace(ln, 'loops=\d+', 'loops=N');
      RETURN NEXT ln;
    END IF;
  END LOOP;
END
$$;

SET test_custom_scan.enable = on;

-- EXPLAIN resolves the custom scan's references through its child in
-- custom_plans.
EXPLAIN (COSTS OFF) SELECT b, count(*) FROM tcs_t GROUP BY b;

-- Each slice's sending Motion is in the custom_ps of a custom scan.
SELECT b, count(*) FROM tcs_t GROUP BY b ORDER BY b;
-- Without a pruned plan, a QE finds the root of its slice by walking the
-- whole executor tree.
SET execute_pruned_plan = off;
SELECT b, count(*) FROM tcs_t GROUP BY b ORDER BY b;
RESET execute_pruned_plan;

-- Statistics of the nodes below a custom scan are collected from all slices.
SELECT tcs_explain('SELECT count(*) FROM tcs_t');

-- Squelching a custom scan reaches the receiving Motion below it, which
-- tells its senders to stop (the custom scan warns if it does not).
SELECT count(*) FROM (SELECT a FROM tcs_t LIMIT 10) s;

-- A rescan with a changed parameter reaches the nodes in custom_ps, so the
-- hash aggregate in the subplan is rebuilt for every outer row.
SET enable_sort = off;
EXPLAIN (COSTS OFF)
SELECT t.a, (SELECT count(*) FROM (SELECT r.b FROM tcs_r r WHERE r.a <= t.a GROUP BY r.b) s)
FROM tcs_r t WHERE t.a <= 5;
SELECT t.a, (SELECT count(*) FROM (SELECT r.b FROM tcs_r r WHERE r.a <= t.a GROUP BY r.b) s)
FROM tcs_r t WHERE t.a <= 5 ORDER BY t.a;
RESET enable_sort;

RESET test_custom_scan.enable;
DROP TABLE tcs_t;
DROP TABLE tcs_r;
DROP FUNCTION tcs_explain(text);
DO $$
BEGIN
  EXECUTE format('ALTER DATABASE %I RESET session_preload_libraries',
                 current_database());
END
$$;
