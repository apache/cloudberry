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

-- Transactional catalogless names and immutable files on QD and QEs.
SET optimizer = off;
SET catalogless.enable = on;
BEGIN;
CREATE TEMP TABLE cs_source AS SELECT g AS id FROM generate_series(1,100) g
DISTRIBUTED BY (id);
CREATE TEMP TABLE cs WITH (catalogless) AS SELECT 1 AS id DISTRIBUTED BY (id);
PREPARE cs_read AS SELECT array_agg(id ORDER BY id) FROM catalogless.cs;
EXECUTE cs_read;
SAVEPOINT outer_save;
DROP TABLE catalogless.cs;
CREATE TEMP TABLE cs WITH (catalogless) AS SELECT 2 AS id DISTRIBUTED BY (id);
SAVEPOINT inner_save;
DROP TABLE catalogless.cs;
CREATE TEMP TABLE cs WITH (catalogless) AS SELECT 3 AS id DISTRIBUTED BY (id);
EXECUTE cs_read;
RELEASE inner_save;
ROLLBACK TO outer_save;
EXECUTE cs_read;
RELEASE outer_save;

-- An outer cursor survives the rollback of an inner cursor.
DECLARE cs_old CURSOR FOR SELECT id FROM catalogless.cs;
SAVEPOINT cursor_save;
DECLARE cs_aborted CURSOR FOR SELECT id FROM catalogless.cs ORDER BY id;
FETCH ALL FROM cs_aborted;
ROLLBACK TO cursor_save;
FETCH ALL FROM cs_old;
CLOSE cs_old;
RELEASE cursor_save;

-- First FETCH inside a savepoint must not give that savepoint reader ownership.
CREATE TEMP TABLE cs_cursor WITH (catalogless) AS
SELECT g AS id FROM generate_series(1,1000) g DISTRIBUTED BY (id);
DECLARE cs_lazy NO SCROLL CURSOR FOR SELECT id > 0 AS positive FROM catalogless.cs_cursor;
SAVEPOINT first_fetch;
FETCH 1 FROM cs_lazy;
ROLLBACK TO first_fetch;
FETCH 1 FROM cs_lazy;
CLOSE cs_lazy;
RELEASE first_fetch;
DROP TABLE catalogless.cs_cursor;

-- A dropped result can coexist with a new result having the same name.
SAVEPOINT drop_save;
DROP TABLE catalogless.cs;
CREATE TEMP TABLE cs WITH (catalogless) AS SELECT id FROM cs_source WHERE id >= 99 DISTRIBUTED BY (id);
EXECUTE cs_read;
ROLLBACK TO drop_save;
EXECUTE cs_read;
RELEASE drop_save;

-- Multiple hidden identities share one name. Undo must restore the right one.
SAVEPOINT first_name;
DROP TABLE catalogless.cs;
CREATE TEMP TABLE cs WITH (catalogless) AS SELECT 11 AS id DISTRIBUTED BY (id);
SAVEPOINT second_name;
DROP TABLE catalogless.cs;
CREATE TEMP TABLE cs WITH (catalogless) AS SELECT 22 AS id DISTRIBUTED BY (id);
ROLLBACK TO second_name;
DO $$ BEGIN
  IF (SELECT id FROM catalogless.cs) IS DISTINCT FROM 11 THEN RAISE EXCEPTION 'lost intermediate binding'; END IF;
END $$;
DROP TABLE catalogless.cs;
CREATE TEMP TABLE cs WITH (catalogless) AS SELECT 33 AS id DISTRIBUTED BY (id);
RELEASE second_name;
ROLLBACK TO first_name;
RELEASE first_name;
DO $$ BEGIN
  IF (SELECT id FROM catalogless.cs) IS DISTINCT FROM 1 THEN RAISE EXCEPTION 'lost original binding'; END IF;
END $$;
SAVEPOINT create_save;
CREATE TEMP TABLE cs_new WITH (catalogless) AS SELECT 8 AS id DISTRIBUTED REPLICATED;
SAVEPOINT create_nested;
DROP TABLE catalogless.cs_new;
RELEASE create_nested;
ROLLBACK TO create_save;
-- The aborted CREATE must release its name and all writer files.
CREATE TEMP TABLE cs_new WITH (catalogless) AS SELECT 10 AS id DISTRIBUTED RANDOMLY;
RELEASE create_save;
SELECT count(*) = 1 AS create_after_rollback_ok, sum(id) = 10 AS restored_rows_ok FROM catalogless.cs_new;

-- Failed CTAS must clean up all segments and allow reuse of the name.
DO $$
BEGIN
  BEGIN
    CREATE TEMP TABLE cs_failed WITH (catalogless) AS
      SELECT id / (id - 75) AS v FROM cs_source DISTRIBUTED RANDOMLY;
    RAISE EXCEPTION 'expected a failed CTAS';
  EXCEPTION WHEN division_by_zero THEN NULL;
  END;
  CREATE TEMP TABLE cs_failed WITH (catalogless) AS SELECT 6 AS id DISTRIBUTED REPLICATED;
END $$;
SELECT * FROM catalogless.cs_failed;
EXECUTE cs_read;
DO $$
BEGIN
  BEGIN
    DROP TABLE catalogless.cs;
    CREATE TEMP TABLE cs WITH (catalogless) AS SELECT 20 AS id DISTRIBUTED REPLICATED;
    RAISE EXCEPTION 'restore old identity';
  EXCEPTION WHEN raise_exception THEN NULL;
  END;
END $$;
EXECUTE cs_read;

-- Committing a nested DROP must leave the name available after RELEASE.
SAVEPOINT commit_drop;
DROP TABLE catalogless.cs_new;
RELEASE commit_drop;
CREATE TEMP TABLE cs_new WITH (catalogless) AS SELECT 11 AS id DISTRIBUTED BY (id);
SELECT * FROM catalogless.cs_new;
DEALLOCATE cs_read;
COMMIT;

-- Repeated internal subtransactions must restore the original binding.
DO $$
BEGIN
  FOR i IN 1..16 LOOP
    BEGIN
      DROP TABLE catalogless.cs;
      CREATE TEMP TABLE cs WITH (catalogless) AS SELECT i AS id DISTRIBUTED BY (id);
      RAISE division_by_zero;
    EXCEPTION WHEN division_by_zero THEN NULL;
    END;
    IF (SELECT id FROM catalogless.cs) IS DISTINCT FROM 1 THEN
      RAISE EXCEPTION 'lost original result after rollback %', i;
    END IF;
  END LOOP;
END $$;
RESET optimizer;
RESET catalogless.enable;
