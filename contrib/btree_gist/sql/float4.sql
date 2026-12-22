-- float4 check

CREATE TABLE float4tmp (a float4);

\copy float4tmp from 'data/float4.data'

SET enable_seqscan=on;

SELECT count(*) FROM float4tmp WHERE a <  -179.0;

SELECT count(*) FROM float4tmp WHERE a <= -179.0;

SELECT count(*) FROM float4tmp WHERE a  = -179.0;

SELECT count(*) FROM float4tmp WHERE a >= -179.0;

SELECT count(*) FROM float4tmp WHERE a >  -179.0;

SELECT a, a <-> '-179.0' FROM float4tmp ORDER BY a <-> '-179.0' LIMIT 3;

CREATE INDEX float4idx ON float4tmp USING gist ( a );

SET enable_seqscan=off;

SELECT count(*) FROM float4tmp WHERE a <  -179.0::float4;

SELECT count(*) FROM float4tmp WHERE a <= -179.0::float4;

SELECT count(*) FROM float4tmp WHERE a  = -179.0::float4;

SELECT count(*) FROM float4tmp WHERE a >= -179.0::float4;

SELECT count(*) FROM float4tmp WHERE a >  -179.0::float4;

EXPLAIN (COSTS OFF)
SELECT a, a <-> '-179.0' FROM float4tmp ORDER BY a <-> '-179.0' LIMIT 3;
SELECT a, a <-> '-179.0' FROM float4tmp ORDER BY a <-> '-179.0' LIMIT 3;

-- ANALYZE of an index expression whose type differs from the opclass's
-- storage type: float4 is passed by value, gbtreekey8 by reference.
CREATE TABLE float4expr (a float4) DISTRIBUTED BY (a);
INSERT INTO float4expr SELECT i FROM generate_series(1, 1000) i;
CREATE INDEX float4expr_idx ON float4expr USING gist (a, abs(a));
ANALYZE float4expr;
SELECT tablename, attname, null_frac, avg_width, n_distinct
  FROM pg_stats WHERE tablename IN ('float4expr', 'float4expr_idx')
  ORDER BY tablename;
DROP TABLE float4expr;
