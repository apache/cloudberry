--
-- Privileges on GUCs in a cluster: a grant, SET and ALTER SYSTEM must have the
-- same effect on the coordinator and on every primary segment.
--
-- src/test/modules/unsafe_tests has the full test of the privileges, but it
-- runs in a single node.  ALTER SYSTEM changes postgresql.auto.conf, so don't
-- run this test in parallel with others.
--
CREATE ROLE regress_guc_granted;
CREATE ROLE regress_guc_other;
CREATE ROLE regress_guc_noinherit NOINHERIT;
GRANT regress_guc_granted TO regress_guc_noinherit WITH INHERIT FALSE, SET TRUE;

-- What the segments see
CREATE FUNCTION regress_guc_on_segments(name text) RETURNS SETOF text
AS $$ SELECT current_setting(name) $$
LANGUAGE sql VOLATILE EXECUTE ON ALL SEGMENTS;
CREATE FUNCTION regress_auto_conf_on_segments(name text) RETURNS SETOF text
AS $$ SELECT coalesce((SELECT setting FROM pg_file_settings
                       WHERE sourcefile LIKE '%postgresql.auto.conf'
                         AND pg_file_settings.name = $1), 'none') $$
LANGUAGE sql VOLATILE EXECUTE ON ALL SEGMENTS;

-- True if the segments' ACLs are all the same as the coordinator's.
CREATE VIEW regress_guc_acl_in_sync AS
SELECT NOT EXISTS (
  SELECT 1
  FROM (SELECT content FROM gp_segment_configuration
        WHERE role = 'p' AND content >= 0) seg
       CROSS JOIN (SELECT oid, parname, paracl::text AS acl
                   FROM pg_parameter_acl) c
       FULL JOIN (SELECT gp_segment_id AS content, oid, parname,
                         paracl::text AS acl
                  FROM gp_dist_random('pg_parameter_acl')) s
       USING (content, oid, parname, acl)
  WHERE seg.content IS NULL OR s.content IS NULL) AS in_sync;

GRANT SET, ALTER SYSTEM ON PARAMETER deadlock_timeout TO regress_guc_granted;
SELECT parname, a.privilege_type
FROM pg_parameter_acl, aclexplode(paracl) a
WHERE a.grantee = 'regress_guc_granted'::regrole ORDER BY 1, 2;
SELECT * FROM regress_guc_acl_in_sync;

--
-- SET
--
SET SESSION AUTHORIZATION regress_guc_granted;
SET deadlock_timeout = '2s';
SHOW deadlock_timeout;
SELECT DISTINCT regress_guc_on_segments('deadlock_timeout');
RESET deadlock_timeout;
SELECT DISTINCT regress_guc_on_segments('deadlock_timeout') = '2s' AS still_set;

-- Set it before the session has any segment processes.  They then get the
-- value when they start.
\c -
SET SESSION AUTHORIZATION regress_guc_granted;
SET deadlock_timeout = '2s';
SELECT DISTINCT regress_guc_on_segments('deadlock_timeout');

-- Not granted
RESET SESSION AUTHORIZATION;
RESET deadlock_timeout;
SET SESSION AUTHORIZATION regress_guc_other;
SET deadlock_timeout = '2s';
SELECT DISTINCT regress_guc_on_segments('deadlock_timeout') = '2s' AS is_set;
RESET SESSION AUTHORIZATION;

-- The same when an ordinary role logged in.  Its segment processes start with
-- only its own privileges.
ALTER ROLE regress_guc_granted LOGIN;
ALTER ROLE regress_guc_other LOGIN;
ALTER ROLE regress_guc_noinherit LOGIN;
GRANT SET ON PARAMETER pljava_vmoptions TO regress_guc_granted;
\! echo "local all regress_guc_granted,regress_guc_other,regress_guc_noinherit trust" >> $COORDINATOR_DATA_DIRECTORY/pg_hba.conf
SELECT pg_reload_conf();
-- Wait until the server has read the new rule.
\! for i in $(seq 100); do psql -X -q regression -U regress_guc_noinherit -c '' 2>/dev/null && break; sleep 0.1; done
\! psql -X regression -U regress_guc_granted -c "SET deadlock_timeout = '2s'" -c "SELECT DISTINCT regress_guc_on_segments('deadlock_timeout')" -c "RESET deadlock_timeout" -c "SELECT DISTINCT regress_guc_on_segments('deadlock_timeout') = '2s' AS still_set"

-- Special characters in the value.  Reading this parameter needs a privilege.
GRANT pg_read_all_settings TO regress_guc_granted;
\! psql -X regression -U regress_guc_granted -c "SET pljava_vmoptions = 'a  b\c'" -c "SELECT DISTINCT regress_guc_on_segments('pljava_vmoptions')"

-- A connection option is also the value to RESET to.
\! PGOPTIONS="$PGOPTIONS -c deadlock_timeout=2s" psql -X regression -U regress_guc_granted -c "SELECT DISTINCT regress_guc_on_segments('deadlock_timeout')" -c "SET deadlock_timeout = '3s'" -c "SELECT DISTINCT regress_guc_on_segments('deadlock_timeout')" -c "RESET deadlock_timeout" -c "SELECT DISTINCT regress_guc_on_segments('deadlock_timeout')"
\! PGOPTIONS="$PGOPTIONS -c deadlock_timeout=2s" psql -X regression -U regress_guc_granted -c "SET deadlock_timeout = '3s'" -c "SELECT DISTINCT regress_guc_on_segments('deadlock_timeout')" -c "RESET deadlock_timeout" -c "SELECT DISTINCT regress_guc_on_segments('deadlock_timeout')"

-- A role that has the privilege only after SET ROLE.  The value stays after
-- RESET ROLE.
\! psql -X regression -U regress_guc_noinherit -c "SET deadlock_timeout = '2s'" -c "SET ROLE regress_guc_granted" -c "SET deadlock_timeout = '2s'" -c "SELECT DISTINCT regress_guc_on_segments('deadlock_timeout')"
\! psql -X regression -U regress_guc_noinherit -c "SET ROLE regress_guc_granted" -c "SET deadlock_timeout = '2s'" -c "RESET ROLE" -c "SELECT DISTINCT regress_guc_on_segments('deadlock_timeout')"

-- A SECURITY DEFINER function can set it for a role that has no privilege.
-- New segment processes then keep their own value, but the query must work.
CREATE FUNCTION regress_guc_set() RETURNS text
AS $$ SELECT set_config('deadlock_timeout', '2s', false) $$
LANGUAGE sql SECURITY DEFINER;
\! psql -X regression -U regress_guc_other -c "SELECT regress_guc_set()" -c "SHOW deadlock_timeout" -c "SELECT count(*) > 0 AS works FROM regress_guc_on_segments('deadlock_timeout')"
DROP FUNCTION regress_guc_set();
\! sed -i '/regress_guc_granted/d' $COORDINATOR_DATA_DIRECTORY/pg_hba.conf
SELECT pg_reload_conf();

--
-- ALTER SYSTEM
--
SET SESSION AUTHORIZATION regress_guc_other;
ALTER SYSTEM SET deadlock_timeout = '2s';
ALTER SYSTEM RESET deadlock_timeout;
SET SESSION AUTHORIZATION regress_guc_granted;
ALTER SYSTEM SET lc_messages = 'C';
RESET SESSION AUTHORIZATION;
SELECT DISTINCT regress_auto_conf_on_segments('deadlock_timeout');

SET SESSION AUTHORIZATION regress_guc_granted;
ALTER SYSTEM SET deadlock_timeout = '2s';
RESET SESSION AUTHORIZATION;
SELECT setting FROM pg_file_settings
WHERE sourcefile LIKE '%postgresql.auto.conf' AND name = 'deadlock_timeout';
SELECT DISTINCT regress_auto_conf_on_segments('deadlock_timeout');

SET SESSION AUTHORIZATION regress_guc_granted;
ALTER SYSTEM RESET deadlock_timeout;
RESET SESSION AUTHORIZATION;
SELECT DISTINCT regress_auto_conf_on_segments('deadlock_timeout');

--
-- REVOKE
--
REVOKE SET ON PARAMETER deadlock_timeout FROM regress_guc_granted;
SELECT * FROM regress_guc_acl_in_sync;
SET SESSION AUTHORIZATION regress_guc_granted;
SET deadlock_timeout = '2s';
RESET SESSION AUTHORIZATION;

-- The last REVOKE removes the catalog entry everywhere.
REVOKE ALTER SYSTEM ON PARAMETER deadlock_timeout FROM regress_guc_granted;
SELECT count(*) FROM pg_parameter_acl WHERE parname = 'deadlock_timeout';
SELECT * FROM regress_guc_acl_in_sync;

DROP VIEW regress_guc_acl_in_sync;
DROP FUNCTION regress_guc_on_segments(text);
DROP FUNCTION regress_auto_conf_on_segments(text);
REVOKE SET ON PARAMETER pljava_vmoptions FROM regress_guc_granted;
DROP ROLE regress_guc_noinherit;
DROP ROLE regress_guc_granted;
DROP ROLE regress_guc_other;
