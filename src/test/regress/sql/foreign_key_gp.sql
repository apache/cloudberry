--
-- GPDB currently does not support foreign key constraints: table can be created
-- with the constraints, but they won't be enforced. Tables operations will ignore
-- the constraints. We should not see errors.
--
CREATE TABLE fk_ref(id int primary key);
CREATE TABLE fk_heap(id int references fk_ref);
CREATE TABLE fk_ao(id int references fk_ref) USING ao_row;
CREATE TABLE fk_co(id int references fk_ref) USING ao_column;
INSERT INTO fk_heap VALUES (1);
INSERT INTO fk_ao VALUES (1);
INSERT INTO fk_co VALUES (1);


--
-- The column list of ON DELETE SET NULL/DEFAULT (col, ...) must be
-- dispatched to the segments, so that pg_constraint.confdelsetcols matches
-- on all of them.
--
CREATE TABLE fk_setcols_ref (a int, b int, PRIMARY KEY (a, b));
CREATE TABLE fk_setcols (a int, b int, c int, d int,
  CONSTRAINT fk_setcols_null FOREIGN KEY (a, c) REFERENCES fk_setcols_ref ON DELETE SET NULL (c));
ALTER TABLE fk_setcols ADD CONSTRAINT fk_setcols_default
  FOREIGN KEY (a, d) REFERENCES fk_setcols_ref ON DELETE SET DEFAULT (d);
SELECT conname, confdelsetcols FROM pg_constraint
  WHERE conrelid = 'fk_setcols'::regclass ORDER BY conname;
SELECT gp_segment_id, conname, confdelsetcols FROM gp_dist_random('pg_constraint')
  WHERE conrelid = 'fk_setcols'::regclass ORDER BY conname, gp_segment_id;
DROP TABLE fk_setcols, fk_setcols_ref;
