--
-- Distribution and nondeterministic collations
--
-- Values that are equal under a distribution key's collation must hash to
-- the same segment, and a redistribution must hash with the collation that
-- defines the equality it serves.  With a nondeterministic collation, values
-- that differ in their bytes can be equal, so hashing their bytes is wrong.
--

-- skip test if not UTF8 server encoding or no ICU support in this build
CREATE TEMP TABLE icu_check (supported bool) DISTRIBUTED RANDOMLY;
DO $$
BEGIN
	PERFORM 'a' < 'b' COLLATE "unicode";
	INSERT INTO icu_check VALUES (true);
EXCEPTION WHEN feature_not_supported THEN
	INSERT INTO icu_check VALUES (false);
END $$;
SELECT getdatabaseencoding() <> 'UTF8' OR NOT supported AS skip_test
  FROM icu_check \gset
\if :skip_test
\quit
\endif

CREATE SCHEMA nondeterministic_coll;
SET search_path = nondeterministic_coll;

CREATE COLLATION case_insensitive (provider = icu, locale = 'und-u-ks-level2',
                                   deterministic = false);

-- A table distributed by a case-insensitive column: all spellings of a value
-- must live on one segment.
CREATE TABLE ci_dist (s text COLLATE case_insensitive) DISTRIBUTED BY (s);
INSERT INTO ci_dist VALUES ('abc'), ('ABC'), ('Abc'), ('aBc'), ('abC'), ('ABc'),
                           ('def'), ('DEF'), ('Def'), ('dEf'), ('deF'), ('DEf');
SELECT lower(s COLLATE "C") AS val, count(*), count(DISTINCT gp_segment_id) AS segs
  FROM ci_dist GROUP BY 1 ORDER BY 1;

-- Lookups on the distribution key, which may be direct-dispatched.
SELECT count(*) FROM ci_dist WHERE s = 'ABC';
SELECT count(*) FROM ci_dist WHERE s IN ('abc', 'DEF');

-- A join on the distribution keys of both tables needs no motion, so it is
-- only right if both tables place equal values alike.
CREATE TABLE ci_dist2 (s text COLLATE case_insensitive, n int) DISTRIBUTED BY (s);
INSERT INTO ci_dist2 VALUES ('abc', 1), ('Def', 2);
SELECT n, count(*) FROM ci_dist JOIN ci_dist2 USING (s) GROUP BY n ORDER BY n;

-- A unique index on the distribution key is enforced per segment.
CREATE UNIQUE INDEX ci_dist2_s ON ci_dist2 (s);
INSERT INTO ci_dist2 VALUES ('ABC', 3);

-- Rows that arrive by INSERT ... SELECT, COPY and UPDATE of the
-- distribution key are placed by the target column's collation, not by the
-- source's.
CREATE TABLE src_c (s text COLLATE "C") DISTRIBUTED BY (s);
INSERT INTO src_c VALUES ('xyz'), ('XYZ'), ('Xyz'), ('xYz'), ('xyZ'), ('XYz');
INSERT INTO ci_dist SELECT s FROM src_c;
COPY ci_dist FROM stdin;
qq
QQ
Qq
qQ
\.
CREATE TABLE ci_upd (id int, s text COLLATE case_insensitive) DISTRIBUTED BY (s);
INSERT INTO ci_upd SELECT i, 'k' || i FROM generate_series(1, 12) i;
UPDATE ci_upd SET s = CASE WHEN id % 2 = 0 THEN 'mm' ELSE 'MM' END;
SELECT lower(s COLLATE "C") AS val, count(*), count(DISTINCT gp_segment_id) AS segs
  FROM ci_dist WHERE s IN ('xyz', 'qq') GROUP BY 1 ORDER BY 1;
SELECT count(*), count(DISTINCT gp_segment_id) AS segs FROM ci_upd WHERE s = 'mm';

-- Grouping, DISTINCT and joins over columns the tables are not distributed
-- by: the redistribution must bring equal values together.
CREATE TABLE ci_rand (id int, s text COLLATE case_insensitive) DISTRIBUTED BY (id);
INSERT INTO ci_rand
  SELECT i, CASE i % 3 WHEN 0 THEN 'b' WHEN 1 THEN 'B' ELSE 'c' END
  FROM generate_series(1, 300) i;
CREATE TABLE ci_rand2 (id int, s text COLLATE case_insensitive) DISTRIBUTED BY (id);
INSERT INTO ci_rand2 SELECT * FROM ci_rand;
ANALYZE ci_rand;
ANALYZE ci_rand2;
SELECT upper(s) AS val, count(*) FROM ci_rand GROUP BY s ORDER BY 1;
SELECT count(DISTINCT s) FROM ci_rand;
SELECT count(*) FROM (SELECT DISTINCT s FROM ci_rand) d;
SELECT count(*) FROM ci_rand r JOIN ci_rand2 r2 USING (s);

-- The table's collation is deterministic, the query's is not: a lookup
-- cannot be direct-dispatched, and grouping must redistribute.
SELECT count(*) FROM src_c WHERE s = 'xyz' COLLATE case_insensitive;
SELECT count(*) FROM (SELECT 1 FROM src_c GROUP BY s COLLATE case_insensitive) g;

-- The other way round, deterministic equality on a case-insensitive key only
-- matches equal bytes.
SELECT count(*) FROM ci_dist WHERE s = 'xyz' COLLATE "C";

-- A subquery redistributed under the case-insensitive collation, joined on
-- its output under the column's own "C" collation.  The subquery's rows are
-- not where a "C" hash would put them, so the join must still redistribute.
CREATE TABLE c_lower (a text COLLATE "C") DISTRIBUTED RANDOMLY;
CREATE TABLE c_upper (c text COLLATE "C") DISTRIBUTED RANDOMLY;
CREATE TABLE c_dist (b text COLLATE "C") DISTRIBUTED BY (b);
INSERT INTO c_lower SELECT 'k' || i FROM generate_series(1, 1000) i;
INSERT INTO c_upper SELECT 'K' || i FROM generate_series(1, 1000) i;
INSERT INTO c_dist SELECT 'k' || i FROM generate_series(1, 1000) i;
ANALYZE c_lower;
ANALYZE c_upper;
ANALYZE c_dist;
SELECT count(*)
  FROM (SELECT a FROM c_lower JOIN c_upper ON a = c COLLATE case_insensitive
        OFFSET 0) s
  JOIN c_dist ON s.a = c_dist.b;

-- Legacy hash operator classes hash by the collation too.
CREATE TABLE ci_legacy (s text COLLATE case_insensitive)
  DISTRIBUTED BY (s cdbhash_text_ops);
INSERT INTO ci_legacy SELECT s FROM ci_dist;
SELECT lower(s COLLATE "C") AS val, count(*), count(DISTINCT gp_segment_id) AS segs
  FROM ci_legacy GROUP BY 1 ORDER BY 1;

RESET search_path;
DROP SCHEMA nondeterministic_coll CASCADE;
