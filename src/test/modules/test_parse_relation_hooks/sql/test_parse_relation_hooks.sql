LOAD 'test_parse_relation_hooks';
CREATE FUNCTION test_set_provider(use_other boolean, enabled boolean)
RETURNS void AS '$libdir/test_parse_relation_hooks', 'test_set_provider'
LANGUAGE C STRICT;
CREATE FUNCTION test_parse_enr(text)
RETURNS boolean AS '$libdir/test_parse_relation_hooks', 'test_parse_enr'
LANGUAGE C STRICT;

CREATE TABLE public.pr_shared(i int) DISTRIBUTED BY (i);
CREATE TABLE public.pr_read(i int) DISTRIBUTED BY (i);
CREATE TABLE public.pr_other(i int) DISTRIBUTED BY (i);
INSERT INTO public.pr_shared VALUES (1);
INSERT INTO public.pr_read VALUES (2);
INSERT INTO public.pr_other VALUES (3);

-- An invalid callback cannot detach the node being traversed.
SELECT * FROM pr_unregister;
-- The same callback would throw if a catalog hit reached it.
CREATE TABLE public.pr_unregister(i int) DISTRIBUTED BY (i);
INSERT INTO pr_unregister VALUES (7);
SELECT i FROM pr_unregister;
SELECT i FROM pr_unregister FOR UPDATE;
DROP TABLE public.pr_unregister;

-- A catalog relation wins. Dropping it exposes the first provider.
PREPARE pr_plan AS SELECT * FROM pr_shared ORDER BY i;
EXECUTE pr_plan;
INSERT INTO pr_shared VALUES (10);
EXECUTE pr_plan;
SELECT * FROM gp_dist_random('pr_shared') ORDER BY i;
DROP TABLE public.pr_shared;
EXECUTE pr_plan;

-- The newest provider wins. A CTE cannot make the target writable.
SELECT test_set_provider(true, true);
EXECUTE pr_plan;
WITH pr_shared AS (SELECT 4 AS i)
INSERT INTO pr_shared SELECT i FROM pr_shared;
EXECUTE pr_plan;
WITH pr_shared AS (SELECT 5 AS i) SELECT * FROM pr_shared;
SELECT test_parse_enr('SELECT * FROM pr_shared') AS enr_wins;
SELECT test_parse_enr('INSERT INTO pr_shared VALUES (11)');
SELECT test_parse_enr('DELETE FROM pr_shared');
SELECT * FROM gp_dist_random('pr_probe');
INSERT INTO pr_probe VALUES (91);
UPDATE pr_probe SET i = 12;
DELETE FROM pr_probe;
SELECT * FROM gp_dist_random('public.pr_read');

-- The first provider takes precedence again but declines pr_alternate.
SELECT test_set_provider(false, false);
SELECT test_set_provider(false, true);
EXECUTE pr_plan;
INSERT INTO pr_shared VALUES (12);
INSERT INTO pr_alternate VALUES (6);
SELECT pr_alternate.i FROM pr_alternate ORDER BY i;
UPDATE pr_shared SET i = 13;
DELETE FROM pr_shared;
MERGE INTO pr_shared p USING public.pr_read r ON p.i = r.i
  WHEN MATCHED THEN DELETE;
SELECT * FROM public.pr_read;
SELECT * FROM public.pr_other ORDER BY i;

-- Both remove operations must invalidate the name in the prepared query.
SELECT test_set_provider(false, false);
EXECUTE pr_plan;
SELECT test_set_provider(true, false);
EXECUTE pr_plan;
DEALLOCATE pr_plan;
DROP TABLE public.pr_read, public.pr_other;
DROP FUNCTION test_set_provider(boolean, boolean), test_parse_enr(text);
