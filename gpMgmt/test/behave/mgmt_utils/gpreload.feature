@gpreload
Feature: gpreload behave tests

    Scenario: Handle case where a table (public.t1) and view (gpreload_schema.t1) have the same name
        Given schema "gpreload_schema" exists in "gpreload_db"
        And there is a regular "heap" table "t1" with column name list "a,b" and column type list "int,int" in schema "public"
        And some data is inserted into table "t1" in schema "public" with column type list "int,int"
        And a view "gpreload_schema.t1" exists on table "t1"
        When the user runs command "echo 'public.t1: a, b' > gpreload_config_file"
        And the user runs "gpreload -d gpreload_db -t gpreload_config_file"
        Then gpreload should return a return code of 0

    Scenario: Reload same-named tables across schemas and verify committed rows
        Given below sql is executed in "gpreload_db" db
            """
            DROP SCHEMA IF EXISTS gpreload_s1 CASCADE;
            DROP SCHEMA IF EXISTS gpreload_s2 CASCADE;
            CREATE SCHEMA gpreload_s1;
            CREATE SCHEMA gpreload_s2;
            CREATE TABLE gpreload_s1.same_t (id int, val text) DISTRIBUTED BY (id);
            CREATE TABLE gpreload_s2.same_t (id int, val text) DISTRIBUTED BY (id);
            INSERT INTO gpreload_s1.same_t VALUES (2, 'b'), (1, 'a');
            INSERT INTO gpreload_s2.same_t VALUES (4, 'd'), (3, 'c');
            CREATE TABLE gpreload_s1.before_fn (fn1 oid, fn2 oid) DISTRIBUTED RANDOMLY;
            INSERT INTO gpreload_s1.before_fn
                SELECT pg_relation_filenode('gpreload_s1.same_t'::regclass),
                       pg_relation_filenode('gpreload_s2.same_t'::regclass);
            """
        When the user runs command "printf 'gpreload_s1.same_t: id\ngpreload_s2.same_t: id desc\n' > gpreload_same_name_cfg"
        And the user runs "gpreload -d gpreload_db -t gpreload_same_name_cfg -a"
        Then gpreload should return a return code of 0
        When execute following sql in db "gpreload_db" and store result in the context
            """
            SELECT CASE
                WHEN (SELECT fn1 FROM gpreload_s1.before_fn) <> pg_relation_filenode('gpreload_s1.same_t'::regclass)
                 AND (SELECT fn2 FROM gpreload_s1.before_fn) <> pg_relation_filenode('gpreload_s2.same_t'::regclass)
                THEN 1 ELSE 0
            END;
            """
        Then validate that following rows are in the stored rows
            | changed |
            | 1       |
        When execute following sql in db "gpreload_db" and store result in the context
            """
            SELECT count(*), string_agg(id::text || ':' || val, ',' ORDER BY id)
            FROM gpreload_s1.same_t;
            """
        Then validate that following rows are in the stored rows
            | count | rows    |
            | 2     | 1:a,2:b |
        When execute following sql in db "gpreload_db" and store result in the context
            """
            SELECT count(*), string_agg(id::text || ':' || val, ',' ORDER BY id)
            FROM gpreload_s2.same_t;
            """
        Then validate that following rows are in the stored rows
            | count | rows    |
            | 2     | 3:c,4:d |
        And the temporary file "gpreload_same_name_cfg" is removed

    Scenario: Reload mixed-case table and sort column without touching lowercase table
        Given below sql is executed in "gpreload_db" db
            """
            DROP TABLE IF EXISTS public.gpreloaditems;
            DROP TABLE IF EXISTS public."GpreloadItems";
            DROP TABLE IF EXISTS public.gpreload_items_fn;
            CREATE TABLE public.gpreloaditems (id int) DISTRIBUTED BY (id);
            CREATE TABLE public."GpreloadItems" (id int, "Value" int) DISTRIBUTED BY (id);
            INSERT INTO public.gpreloaditems VALUES (1);
            INSERT INTO public."GpreloadItems" VALUES (2, 200), (3, 50);
            CREATE TABLE public.gpreload_items_fn (fn_lower oid, fn_mixed oid) DISTRIBUTED RANDOMLY;
            INSERT INTO public.gpreload_items_fn
                SELECT pg_relation_filenode('public.gpreloaditems'::regclass),
                       pg_relation_filenode('"public"."GpreloadItems"'::regclass);
            """
        When the user runs command "echo 'public.GpreloadItems: Value' > gpreload_mixed_case_cfg"
        And the user runs "gpreload -d gpreload_db -t gpreload_mixed_case_cfg -a"
        Then gpreload should return a return code of 0
        When execute following sql in db "gpreload_db" and store result in the context
            """
            SELECT CASE
                WHEN (SELECT fn_lower FROM public.gpreload_items_fn) = pg_relation_filenode('public.gpreloaditems'::regclass)
                 AND (SELECT fn_mixed FROM public.gpreload_items_fn) <> pg_relation_filenode('"public"."GpreloadItems"'::regclass)
                THEN 1 ELSE 0
            END;
            """
        Then validate that following rows are in the stored rows
            | matched |
            | 1       |
        When execute following sql in db "gpreload_db" and store result in the context
            """
            SELECT count(*), string_agg(id::text, ',' ORDER BY id)
            FROM public.gpreloaditems;
            """
        Then validate that following rows are in the stored rows
            | count | rows |
            | 1     | 1    |
        When execute following sql in db "gpreload_db" and store result in the context
            """
            SELECT count(*), string_agg(id::text || ':' || "Value"::text, ',' ORDER BY id)
            FROM public."GpreloadItems";
            """
        Then validate that following rows are in the stored rows
            | count | rows       |
            | 2     | 2:200,3:50 |
        And the temporary file "gpreload_mixed_case_cfg" is removed

    Scenario: Reload attached leaf partition with different column order
        Given below sql is executed in "gpreload_db" db
            """
            DROP TABLE IF EXISTS public.gpreload_orders CASCADE;
            CREATE TABLE public.gpreload_orders (id int, price int, quantity int)
                DISTRIBUTED BY (id) PARTITION BY RANGE (id);
            CREATE TABLE public.gpreload_orders_p1 (id int, quantity int, price int)
                DISTRIBUTED BY (id);
            ALTER TABLE public.gpreload_orders ATTACH PARTITION public.gpreload_orders_p1
                FOR VALUES FROM (0) TO (100);
            CREATE TABLE public.gpreload_orders_p2 PARTITION OF public.gpreload_orders
                FOR VALUES FROM (100) TO (200);
            INSERT INTO public.gpreload_orders VALUES (1, 1000, 3), (101, 2000, 5);
            """
        When the user runs command "echo 'public.gpreload_orders_p1: id' > gpreload_leaf_cfg"
        And the user runs "gpreload -d gpreload_db -t gpreload_leaf_cfg -a"
        Then gpreload should return a return code of 0
        When execute following sql in db "gpreload_db" and store result in the context
            """
            SELECT count(*), string_agg(id::text || ':' || price::text || ':' || quantity::text, ',' ORDER BY id)
            FROM public.gpreload_orders;
            """
        Then validate that following rows are in the stored rows
            | count | rows                |
            | 2     | 1:1000:3,101:2000:5 |
        And the temporary file "gpreload_leaf_cfg" is removed

    Scenario: Reject ordinary inheritance parent table without modifying rows
        Given below sql is executed in "gpreload_db" db
            """
            DROP TABLE IF EXISTS public.gpreload_inh_parent CASCADE;
            CREATE TABLE public.gpreload_inh_parent (id int) DISTRIBUTED BY (id);
            CREATE TABLE public.gpreload_inh_child (extra int)
                INHERITS (public.gpreload_inh_parent) DISTRIBUTED BY (id);
            INSERT INTO public.gpreload_inh_parent VALUES (1);
            INSERT INTO public.gpreload_inh_child VALUES (2, 777);
            """
        When the user runs command "echo 'public.gpreload_inh_parent: id' > gpreload_inh_cfg"
        And the user runs "gpreload -d gpreload_db -t gpreload_inh_cfg -a"
        Then gpreload should return a return code of 2
        And gpreload should print "Inheritance parent table public.gpreload_inh_parent is not supported by gpreload" escaped to stdout
        When execute following sql in db "gpreload_db" and store result in the context
            """
            SELECT count(*), string_agg(id::text, ',' ORDER BY id)
            FROM ONLY public.gpreload_inh_parent;
            """
        Then validate that following rows are in the stored rows
            | count | rows |
            | 1     | 1    |
        When execute following sql in db "gpreload_db" and store result in the context
            """
            SELECT count(*), string_agg(id::text || ':' || extra::text, ',' ORDER BY id)
            FROM public.gpreload_inh_child;
            """
        Then validate that following rows are in the stored rows
            | count | rows  |
            | 1     | 2:777 |
        And the temporary file "gpreload_inh_cfg" is removed

    Scenario: Abort reload when BEFORE INSERT trigger skips rows
        Given below sql is executed in "gpreload_db" db
            """
            DROP TABLE IF EXISTS public.gpreload_trig CASCADE;
            DROP FUNCTION IF EXISTS public.gpreload_filter_row();
            CREATE TABLE public.gpreload_trig (id int) DISTRIBUTED BY (id);
            INSERT INTO public.gpreload_trig VALUES (1), (2);
            CREATE FUNCTION public.gpreload_filter_row()
            RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.id = 2 THEN
                    RETURN NULL;
                END IF;
                RETURN NEW;
            END;
            $$;
            CREATE TRIGGER gpreload_skip_two
            BEFORE INSERT ON public.gpreload_trig
            FOR EACH ROW EXECUTE FUNCTION public.gpreload_filter_row();
            """
        When the user runs command "echo 'public.gpreload_trig: id' > gpreload_trig_cfg"
        And the user runs "gpreload -d gpreload_db -t gpreload_trig_cfg -a"
        Then gpreload should return a return code of 2
        And gpreload should print "Inserted row count(1) does not match temp table(2)" escaped to stdout
        When execute following sql in db "gpreload_db" and store result in the context
            """
            SELECT count(*), string_agg(id::text, ',' ORDER BY id)
            FROM public.gpreload_trig;
            """
        Then validate that following rows are in the stored rows
            | count | rows |
            | 2     | 1,2  |
        And the temporary file "gpreload_trig_cfg" is removed
