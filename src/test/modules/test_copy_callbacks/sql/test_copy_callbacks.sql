CREATE EXTENSION test_copy_callbacks;
CREATE TABLE public.test (a INT, b INT, c INT);
INSERT INTO public.test VALUES (1, 2, 3), (12, 34, 56), (123, 456, 789);
SELECT test_copy_to_callback('public.test'::pg_catalog.regclass);

-- Cloudberry: the segments send the rows to the coordinator, which calls
-- the callback once per row.
CREATE TABLE public.test_one_seg (a INT, b TEXT) DISTRIBUTED BY (a);
INSERT INTO public.test_one_seg VALUES (1, 'x'), (1, NULL), (1, 'a\b');
SELECT test_copy_to_callback('public.test_one_seg'::pg_catalog.regclass);

-- An empty table: no callback, 0 rows.
CREATE TABLE public.test_empty (a INT) DISTRIBUTED BY (a);
SELECT test_copy_to_callback('public.test_empty'::pg_catalog.regclass);

-- A replicated table: the rows of one replica only.
CREATE TABLE public.test_repl (a INT, b INT) DISTRIBUTED REPLICATED;
INSERT INTO public.test_repl VALUES (1, 2), (3, 4);
SELECT test_copy_to_callback('public.test_repl'::pg_catalog.regclass);

-- A COPY run earlier in the session must not be the statement that the
-- callback's COPY sends to the segments.
COPY public.test_one_seg TO STDOUT;
SELECT test_copy_to_callback('public.test_repl'::pg_catalog.regclass);
BEGIN;
COPY public.test_one_seg (b) TO STDOUT;
SELECT test_copy_to_callback('public.test_repl'::pg_catalog.regclass);
COMMIT;

-- The segments can't apply row-level security to the COPY they get, so the
-- coordinator rejects it.  The table's owner is not subject to the policy.
CREATE TABLE public.test_rls (a INT, b TEXT) DISTRIBUTED BY (a);
INSERT INTO public.test_rls VALUES (1, 'x'), (1, 'y');
ALTER TABLE public.test_rls ENABLE ROW LEVEL SECURITY;
CREATE POLICY p ON public.test_rls USING (b = 'x');
SELECT test_copy_to_callback('public.test_rls'::pg_catalog.regclass);
SET client_min_messages = warning;
CREATE ROLE regress_copy_callback_user;
RESET client_min_messages;
GRANT SELECT ON public.test_rls TO regress_copy_callback_user;
SET ROLE regress_copy_callback_user;
SELECT test_copy_to_callback('public.test_rls'::pg_catalog.regclass);
RESET ROLE;
DROP TABLE public.test_rls;
DROP ROLE regress_copy_callback_user;

-- A catalog table is on the coordinator, so its COPY is not dispatched.
SELECT test_copy_to_callback('pg_catalog.gp_id'::pg_catalog.regclass);
