-- A non-superuser session must finish DTX prepared under a different role.
-- Keep abort errors and retry warnings visible.

-- Use the same explicit database in runner sessions and external psql sessions.
0: CREATE DATABASE dtx_role_db;
2: @db_name dtx_role_db: SET client_min_messages = error;
2: CREATE EXTENSION IF NOT EXISTS gp_inject_fault;
2: CREATE ROLE dtx_role_login LOGIN NOINHERIT;
2: ALTER ROLE dtx_role_login SET dtx_phase2_retry_second = 10;
-- Keep abort warnings visible even after transaction-local GUCs are reset.
2: ALTER ROLE dtx_role_login SET client_min_messages = warning;
2: CREATE ROLE dtx_role_other LOGIN;
2: CREATE ROLE dtx_role_owner;
2: GRANT dtx_role_owner TO dtx_role_login;
2: CREATE TABLE dtx_role_test (a int) DISTRIBUTED BY (a);
2: GRANT ALL ON dtx_role_test TO dtx_role_owner;

-- gpinitsystem permits local connections only for the bootstrap role.
-- Allow the retry cases to authenticate as the non-superuser test role.
! echo 'local dtx_role_db dtx_role_login trust # dtx_role' >> "$COORDINATOR_DATA_DIRECTORY/pg_hba.conf";
2: SELECT pg_reload_conf();

1: @db_name dtx_role_db: SET client_min_messages = error;
-- Disable retries here so a reconnect as the superuser cannot hide the bug.
1: SET dtx_phase2_retry_second = 0;
1: SET SESSION AUTHORIZATION dtx_role_login;

-- Normal two-phase commit; SET LOCAL ROLE must reset afterwards.
1: BEGIN;
1: SET LOCAL ROLE dtx_role_owner;
1: INSERT INTO dtx_role_test SELECT generate_series(1, 30);
1: COMMIT;
1: SELECT current_user = 'dtx_role_login' AS ok;
2: SELECT count(*) = 30 AND count(DISTINCT gp_segment_id) > 1 AS ok FROM dtx_role_test;
2: SELECT count(*) = 0 AS ok FROM gp_dist_random('pg_prepared_xacts');

-- set_config(..., true) has the same transaction-local role semantics.
1: BEGIN;
1: SELECT set_config('role', 'dtx_role_owner', true);
1: INSERT INTO dtx_role_test SELECT generate_series(1, 30);
1: COMMIT;
1: SELECT current_user = 'dtx_role_login' AS ok;
2: SELECT count(*) = 60 AS ok FROM dtx_role_test;
2: SELECT count(*) = 0 AS ok FROM gp_dist_random('pg_prepared_xacts');

-- SQL completion must still reject a different owner. Prepare through DTX
-- so the ownership checks exercise a real distributed transaction on a QE.
1: BEGIN;
1: SET LOCAL ROLE dtx_role_owner;
1: INSERT INTO dtx_role_test SELECT generate_series(1, 30);
-- Fires on QD after all QEs prepared, before phase two.
2: SELECT gp_inject_fault('transaction_abort_after_distributed_prepared', 'suspend', dbid) FROM gp_segment_configuration WHERE role = 'p' AND content = -1;
1&: COMMIT;
2: SELECT gp_wait_until_triggered_fault('transaction_abort_after_distributed_prepared', 1, dbid) FROM gp_segment_configuration WHERE role = 'p' AND content = -1;
0U: @db_name dtx_role_db: SET client_min_messages = error;
0U: SET SESSION AUTHORIZATION dtx_role_other;
0U: SELECT count(*) = 1 AS ok FROM pg_prepared_xacts WHERE owner = 'dtx_role_owner' AND database = current_database();
0U: @post_run 'get_tuple_cell DTX_ROLE_GID 1 1; echo "$DTX_ROLE_GID" | sed -E "s/^[0-9]+$/DTX_GID/"': SELECT gid FROM pg_prepared_xacts WHERE owner = 'dtx_role_owner' AND database = current_database();
0U: @pre_run 'create_sub @DTX_ROLE_GID "$DTX_ROLE_GID"': COMMIT PREPARED '@DTX_ROLE_GID';
0U: @pre_run 'create_sub @DTX_ROLE_GID "$DTX_ROLE_GID"': ROLLBACK PREPARED '@DTX_ROLE_GID';
0U: SELECT count(*) = 1 AS ok FROM pg_prepared_xacts WHERE owner = 'dtx_role_owner' AND database = current_database();
0Uq:
2: SELECT gp_inject_fault('transaction_abort_after_distributed_prepared', 'reset', dbid) FROM gp_segment_configuration WHERE role = 'p' AND content = -1;
1<:
2: SELECT count(*) = 90 AS ok FROM dtx_role_test;
2: SELECT count(*) = 0 AS ok FROM gp_dist_random('pg_prepared_xacts');

-- Retry needs a real LOGIN: SESSION AUTHORIZATION would reconnect as superuser.
-- The three-argument fault helper fires once (start_occurrence = end_occurrence = 1).
-- The first COMMIT PREPARED fails; retry must finish under the session role.
2: SELECT gp_inject_fault('finish_prepared_start_of_function', 'error', dbid) FROM gp_segment_configuration WHERE role = 'p' AND content = 0;
! psql -X -q -v ON_ERROR_STOP=1 -U dtx_role_login -d dtx_role_db -c "SET client_min_messages = error; BEGIN; SET LOCAL ROLE dtx_role_owner; INSERT INTO dtx_role_test SELECT generate_series(1, 30); COMMIT";
2: SELECT gp_inject_fault('finish_prepared_start_of_function', 'status', dbid) LIKE '%num times hit:''1''%' AS fired FROM gp_segment_configuration WHERE role = 'p' AND content = 0;
2: SELECT gp_inject_fault('finish_prepared_start_of_function', 'reset', dbid) FROM gp_segment_configuration WHERE role = 'p' AND content = 0;
2: SELECT count(*) = 120 AS ok FROM dtx_role_test;
2: SELECT count(*) = 0 AS ok FROM gp_dist_random('pg_prepared_xacts');

-- Isolate reconnect from SET LOCAL cleanup: this role survives PREPARE.
-- Only the injected error forces a retry; the new QE connects as the login user.
2: SELECT gp_inject_fault('finish_prepared_start_of_function', 'error', dbid) FROM gp_segment_configuration WHERE role = 'p' AND content = 0;
! psql -X -q -v ON_ERROR_STOP=1 -U dtx_role_login -d dtx_role_db -c "SET client_min_messages = error; SET ROLE dtx_role_owner; BEGIN; INSERT INTO dtx_role_test SELECT generate_series(1, 30); COMMIT; SELECT current_user = 'dtx_role_owner' AS ok";
2: SELECT gp_inject_fault('finish_prepared_start_of_function', 'status', dbid) LIKE '%num times hit:''1''%' AS fired FROM gp_segment_configuration WHERE role = 'p' AND content = 0;
2: SELECT gp_inject_fault('finish_prepared_start_of_function', 'reset', dbid) FROM gp_segment_configuration WHERE role = 'p' AND content = 0;
2: SELECT count(*) = 150 AS ok FROM dtx_role_test;
2: SELECT count(*) = 0 AS ok FROM gp_dist_random('pg_prepared_xacts');

-- Abort after all segments prepared.
-- Compare all warnings too: handing abort off to DTX recovery must fail the test,
-- even if recovery removes the prepared transaction before the count below.
2: SELECT gp_inject_fault('transaction_abort_after_distributed_prepared', 'error', dbid) FROM gp_segment_configuration WHERE role = 'p' AND content = -1;
! psql -X -q -v ON_ERROR_STOP=1 -U dtx_role_login -d dtx_role_db -c "BEGIN; SET LOCAL ROLE dtx_role_owner; INSERT INTO dtx_role_test SELECT generate_series(1, 30); COMMIT";
2: SELECT gp_inject_fault('transaction_abort_after_distributed_prepared', 'status', dbid) LIKE '%num times hit:''1''%' AS fired FROM gp_segment_configuration WHERE role = 'p' AND content = -1;
2: SELECT gp_inject_fault('transaction_abort_after_distributed_prepared', 'reset', dbid) FROM gp_segment_configuration WHERE role = 'p' AND content = -1;
2: SELECT count(*) = 150 AS ok FROM dtx_role_test;
2: SELECT count(*) = 0 AS ok FROM gp_dist_random('pg_prepared_xacts');

-- Abort after all segments prepared; fail the first ABORT PREPARED to exercise retry.
2: SELECT gp_inject_fault('transaction_abort_after_distributed_prepared', 'error', dbid) FROM gp_segment_configuration WHERE role = 'p' AND content = -1;
2: SELECT gp_inject_fault('finish_prepared_start_of_function', 'error', dbid) FROM gp_segment_configuration WHERE role = 'p' AND content = 0;
! psql -X -q -v ON_ERROR_STOP=1 -U dtx_role_login -d dtx_role_db -c "BEGIN; SET LOCAL ROLE dtx_role_owner; INSERT INTO dtx_role_test SELECT generate_series(1, 30); COMMIT";
2: SELECT gp_inject_fault('transaction_abort_after_distributed_prepared', 'status', dbid) LIKE '%num times hit:''1''%' AS fired FROM gp_segment_configuration WHERE role = 'p' AND content = -1;
2: SELECT gp_inject_fault('finish_prepared_start_of_function', 'status', dbid) LIKE '%num times hit:''1''%' AS fired FROM gp_segment_configuration WHERE role = 'p' AND content = 0;
2: SELECT gp_inject_fault('transaction_abort_after_distributed_prepared', 'reset', dbid) FROM gp_segment_configuration WHERE role = 'p' AND content = -1;
2: SELECT gp_inject_fault('finish_prepared_start_of_function', 'reset', dbid) FROM gp_segment_configuration WHERE role = 'p' AND content = 0;
2: SELECT count(*) = 150 AS ok FROM dtx_role_test;
2: SELECT count(*) = 0 AS ok FROM gp_dist_random('pg_prepared_xacts');

-- A session-level SET ROLE survives a two-phase commit.
1: SET ROLE dtx_role_owner;
1: BEGIN;
1: INSERT INTO dtx_role_test SELECT generate_series(1, 30);
1: COMMIT;
1: SELECT current_user = 'dtx_role_owner' AS ok;
1: RESET ROLE;

-- An autocommit insert preserves the session-level role.
1: SET gp_enable_direct_dispatch = on;
1: SET ROLE dtx_role_owner;
1: INSERT INTO dtx_role_test VALUES (1);
1: SELECT current_user = 'dtx_role_owner' AS ok;
1: RESET ROLE;
2: SELECT count(*) = 181 AS ok FROM dtx_role_test;

1: RESET SESSION AUTHORIZATION;

-- Remove only the authentication rule added by this test.
! perl -ni -e 'print unless /# dtx_role$/' "$COORDINATOR_DATA_DIRECTORY/pg_hba.conf";
2: SELECT pg_reload_conf();

2: DROP TABLE dtx_role_test;
2: DROP ROLE dtx_role_login;
2: DROP ROLE dtx_role_other;
2: DROP ROLE dtx_role_owner;
1q:
2q:
0: DROP DATABASE dtx_role_db;
