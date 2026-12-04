-- A comparison with different argument collations must fall back, since ORCA
-- can commute the operator and lose the common input collation. Comparisons
-- where both arguments have the same C collation remain supported.
CREATE TABLE collate_mixed_input (c0 text COLLATE "C", c1 char(383))
DISTRIBUTED REPLICATED;
INSERT INTO collate_mixed_input VALUES
    ('', E'\tt}'), ('', '[zzz]'), ('', '0'), ('', 'true');
ANALYZE collate_mixed_input;
SET optimizer = on;
EXPLAIN (COSTS OFF)
SELECT SUM(count) FROM
    (SELECT (current_schema() < c1)::int AS count FROM collate_mixed_input) s;
SELECT SUM(count) FROM
    (SELECT (current_schema() < c1)::int AS count FROM collate_mixed_input) s;

CREATE TABLE collate_same_input (c1 name, c2 name) DISTRIBUTED REPLICATED;
INSERT INTO collate_same_input VALUES ('a', 'b'), ('x', 'x');
EXPLAIN (COSTS OFF)
SELECT * FROM collate_same_input WHERE c1 = c2;
SELECT * FROM collate_same_input WHERE c1 = c2;
DROP TABLE collate_mixed_input, collate_same_input;
RESET optimizer;
