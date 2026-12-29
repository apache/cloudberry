-- Licensed to the Apache Software Foundation (ASF) under one or more
-- contributor license agreements.  See the NOTICE file distributed with
-- this work for additional information regarding copyright ownership.
-- The ASF licenses this file to You under the Apache License, Version 2.0
-- (the "License"); you may not use this file except in compliance with
-- the License.  You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- No BEGIN around CTAS. A second statement must see the committed result.
\pset format unaligned
\pset tuples_only on
SET optimizer = off;
-- Disabled EXPLAIN must leave the session without a temporary schema.
SET catalogless.enable = off;
EXPLAIN CREATE TEMP TABLE cls_disabled WITH (catalogless) AS SELECT 1 AS i;
SELECT pg_my_temp_schema() = 0;
SET catalogless.enable = on;
SET gp_enable_direct_dispatch = on;
CREATE TEMP TABLE cls WITH (catalogless) AS
SELECT i FROM generate_series(1,3) i DISTRIBUTED BY (i);
-- Both successful planning and a planner error must restore the session GUC.
SHOW gp_enable_direct_dispatch;
EXPLAIN SELECT 1 / 0 FROM catalogless.cls;
SHOW gp_enable_direct_dispatch;
RESET gp_enable_direct_dispatch;
PREPARE cls_read AS SELECT array_agg(i ORDER BY i) FROM catalogless.cls;
EXECUTE cls_read;
SELECT to_regclass('catalogless.cls') IS NULL;

-- Undo a top-level DROP and a new identity, including a released subxact.
BEGIN;
DROP TABLE catalogless.cls;
CREATE TEMP TABLE cls WITH (catalogless) AS SELECT 42 AS i DISTRIBUTED REPLICATED;
EXECUTE cls_read;
ROLLBACK;
EXECUTE cls_read;
BEGIN;
SAVEPOINT s;
DROP TABLE catalogless.cls;
RELEASE s;
ROLLBACK;
EXECUTE cls_read;
DEALLOCATE cls_read;

-- A held portal materializes the remainder at commit.
BEGIN;
DECLARE cls_hold CURSOR WITH HOLD FOR SELECT i FROM catalogless.cls WHERE i <= 3 ORDER BY i;
FETCH 1 FROM cls_hold;
COMMIT;
FETCH ALL FROM cls_hold;
CLOSE cls_hold;

-- A live reader must stop DISCARD TEMP before core clears the namespace.
CREATE TEMP TABLE cls_heap AS SELECT 17 AS i DISTRIBUTED BY (i);
BEGIN;
DECLARE cls_busy CURSOR FOR SELECT i FROM catalogless.cls ORDER BY i;
SAVEPOINT before_discard;
DISCARD TEMP;
ROLLBACK TO before_discard;
FETCH 2 FROM cls_busy;
CLOSE cls_busy;
COMMIT;
SELECT i FROM cls_heap;
-- An ordinary distributed plan may run on a writer QE too.
DO $$
BEGIN
  BEGIN
    INSERT INTO cls_heap
      SELECT i + length(catalogless.catalogless_discard_internal()::text) FROM cls_heap;
    RAISE EXCEPTION 'user query discarded writer state';
  EXCEPTION WHEN feature_not_supported THEN
    IF SQLERRM NOT LIKE '%catalogless_discard_internal%' THEN RAISE; END IF;
  END;
  BEGIN
    PERFORM catalogless.catalogless_drop_internal('missing', 1) FROM cls_heap;
    RAISE EXCEPTION 'user query entered the internal drop function';
  EXCEPTION WHEN feature_not_supported THEN
    IF SQLERRM NOT LIKE '%catalogless_drop_internal%' THEN RAISE; END IF;
  END;
END $$;
SELECT count(*) FROM catalogless.cls;
DROP TABLE cls_heap;

-- A result used only by an initplan stays pinned until the cursor closes.
BEGIN;
DECLARE cls_nested CURSOR FOR SELECT (SELECT max(i) FROM catalogless.cls);
SAVEPOINT busy;
DROP TABLE catalogless.cls;
ROLLBACK TO busy;
FETCH ALL FROM cls_nested;
CLOSE cls_nested;
DROP TABLE catalogless.cls;
ROLLBACK;

-- The coordinator rejects user PREPARE before the pre-prepare callback.
BEGIN;
CREATE TEMP TABLE cls_2pc WITH (catalogless) AS SELECT * FROM catalogless.cls DISTRIBUTED BY (i);
PREPARE TRANSACTION 'catalogless_session_prepare';
ROLLBACK;
SELECT count(*), sum(i) FROM catalogless.cls;

-- Reject DELETE ROWS before planning the source or reserving the name.
DO $$
DECLARE cmd text;
BEGIN
  FOREACH cmd IN ARRAY ARRAY['CREATE', 'EXPLAIN CREATE'] LOOP
    BEGIN
      EXECUTE cmd || ' TEMP TABLE cls_keep WITH (catalogless) ON COMMIT DELETE ROWS AS SELECT 1/0 AS i DISTRIBUTED BY (i)';
      RAISE EXCEPTION 'catalogless accepted ON COMMIT DELETE ROWS';
    EXCEPTION WHEN feature_not_supported THEN
      IF SQLERRM NOT LIKE '%ON COMMIT DELETE ROWS%' THEN RAISE; END IF;
    END;
  END LOOP;
END $$;
-- Ordinary temporary tables retain all their ON COMMIT options.
BEGIN;
CREATE TEMP TABLE cls_plain WITH (catalogless=false) ON COMMIT DELETE ROWS AS
SELECT * FROM catalogless.cls DISTRIBUTED BY (i);
CREATE TEMP TABLE cls_keep WITH (catalogless) ON COMMIT PRESERVE ROWS AS
SELECT * FROM catalogless.cls DISTRIBUTED RANDOMLY;
CREATE TEMP TABLE cls_short WITH (catalogless) ON COMMIT DROP AS
SELECT * FROM catalogless.cls DISTRIBUTED BY (i);
PREPARE cls_keep_read AS SELECT count(*), sum(i) FROM catalogless.cls_keep;
EXECUTE cls_keep_read;
SELECT count(*) FROM catalogless.cls_short;
COMMIT;
EXECUTE cls_keep_read;
DEALLOCATE cls_keep_read;
SELECT count(*) FROM cls_plain;
DROP TABLE cls_plain;
SELECT * FROM catalogless.cls_short;

-- Top-level abort of a new result must release its name.
BEGIN;
CREATE TEMP TABLE cls_new WITH (catalogless) AS SELECT 1 AS i DISTRIBUTED REPLICATED;
ROLLBACK;
CREATE TEMP TABLE cls_new WITH (catalogless) AS SELECT 2 AS i DISTRIBUTED REPLICATED;
SELECT * FROM catalogless.cls_new;
DROP TABLE catalogless.cls_new;
SET catalogless.enable = off;
-- A collision cannot bypass the creation switch. Ordinary CTAS still skips.
CREATE TEMP TABLE cls_heap USING heap AS SELECT 17 AS i DISTRIBUTED BY (i);
CREATE TEMP TABLE IF NOT EXISTS cls_heap WITH (catalogless) AS SELECT 1/0 AS i;
EXPLAIN CREATE TEMP TABLE IF NOT EXISTS cls WITH (catalogless) AS SELECT 1/0 AS i;
CREATE TEMP TABLE IF NOT EXISTS cls_heap WITH (catalogless=false) AS SELECT 1/0 AS i;
SELECT i FROM cls_heap;
DROP TABLE cls_heap;
SELECT count(*) FROM catalogless.cls;
SET catalogless.enable = on;
BEGIN;
DISCARD TEMP;
ROLLBACK;
SELECT count(*) FROM catalogless.cls;
DISCARD TEMP;
CREATE TEMP TABLE cls WITH (catalogless) AS SELECT 20 AS i DISTRIBUTED REPLICATED;
SELECT * FROM catalogless.cls;
-- Direct calls must not silently clear the session.
SELECT catalogless.catalogless_discard_internal();
SELECT * FROM catalogless.cls;
DISCARD ALL;
SET catalogless.enable = on;
CREATE TEMP TABLE cls WITH (catalogless) AS SELECT 30 AS i DISTRIBUTED REPLICATED;
SELECT * FROM catalogless.cls;
DROP TABLE catalogless.cls;
RESET catalogless.enable;
RESET optimizer;
