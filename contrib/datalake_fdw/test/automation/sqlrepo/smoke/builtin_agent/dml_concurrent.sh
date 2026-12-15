#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
# dml_concurrent.sh -- sessions UPDATE, DELETE and INSERT one Builtin table
# at once.
#
# An UPDATE or DELETE locks the table's version before it reads it, so a
# writer that comes after waits for it and then reads what it committed:
# every statement succeeds and no change is lost.  Each updater increments a
# counter row of its own and one they all share, so a lost update shows as a
# counter short of the number of UPDATEs, and two UPDATEs of one row that both
# went through as two rows where there was one; inserters add rows a deleter
# removes, so a row deleted twice or not at all shows in the count.  With the global deadlock detector
# off -- Cloudberry's default -- UPDATE and DELETE also take a table lock that
# serializes them; with it on they do not, and the version's lock is what
# does.  The script runs against whichever the cluster has.
#
# Then the isolation levels, with another session's commit made while a
# transaction is open: under REPEATABLE READ an UPDATE or DELETE may only
# change the version the transaction's snapshot sees, and one committed since
# -- before the statement, or while it waited for the version's lock -- is a
# serialization failure, as for a heap row.  READ COMMITTED changes what was
# committed, and an INSERT conflicts with nothing at either level.
#
# Runs against the cluster the environment names (PGHOST, PGPORT, ...), in a
# database of its own that it creates and drops, with the agent and the S3
# service DATALAKE_TEST_AGENT_ENDPOINT and DATALAKE_TEST_S3_* name.

set -u

DB=datalake_dml_concurrent
UPDATERS=${UPDATERS:-4}
INSERTERS=${INSERTERS:-2}
ROUNDS=${ROUNDS:-6}
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

psql_db() { psql -X -q -v ON_ERROR_STOP=1 -At -d "$DB" "$@"; }

dropdb --if-exists "$DB" 2>/dev/null && createdb "$DB" || exit 1

# The keys go to psql as variables, never on a command line or in output.
psql_db \
	-v endpoint="$DATALAKE_TEST_AGENT_ENDPOINT" \
	-v s3_endpoint="$DATALAKE_TEST_S3_ENDPOINT" \
	-v bucket="$DATALAKE_TEST_S3_BUCKET" \
	-v access_key="$DATALAKE_TEST_S3_ACCESS_KEY" \
	-v secret_key="$DATALAKE_TEST_S3_SECRET_KEY" \
	-v region="${DATALAKE_TEST_S3_REGION:-us-east-1}" \
	-v path_style="${DATALAKE_TEST_S3_PATH_STYLE:-true}" <<'EOF' > /dev/null || exit 1
SET client_min_messages = warning;
CREATE EXTENSION datalake_fdw;
CREATE EXTENSION datalake_fdw_test;
SELECT format('ALTER DATABASE %I SET datalake_fdw.agent_address = %L',
			  current_database(), :'endpoint') \gexec
SELECT format('s3://%s/datalake_dml_concurrent/%s', :'bucket',
			  to_char(clock_timestamp(), 'YYYYMMDDHH24MISSUS')) AS base \gset
CREATE SERVER dldc_vol FOREIGN DATA WRAPPER iceberg_volume_fdw
  OPTIONS (base_path :'base', endpoint :'s3_endpoint', region :'region',
		   path_style_access :'path_style');
CREATE USER MAPPING FOR CURRENT_USER SERVER dldc_vol
  OPTIONS (access_key_id :'access_key', secret_access_key :'secret_key');
CREATE SERVER dldc_cat FOREIGN DATA WRAPPER iceberg_catalog_fdw
  OPTIONS (type 'builtin');
EOF
psql_db -c "CREATE TABLE dldc_t (kind text, w int, k int) USING iceberg
			WITH (catalog = 'dldc_cat', volume = 'dldc_vol', purge_on_drop = true)" || exit 1
psql_db -c "INSERT INTO dldc_t SELECT 'counter', w, 0 FROM generate_series(0, $UPDATERS) w" || exit 1
gdd=$(psql_db -c "SHOW gp_enable_global_deadlock_detector")

for w in $(seq 1 "$UPDATERS"); do
	(
		for r in $(seq 1 "$ROUNDS"); do
			psql_db -c "UPDATE dldc_t SET k = k + 1 WHERE kind = 'counter' AND w IN (0, $w)" 2>&1
		done
	) > "$WORK/updater_$w.out" &
done
for w in $(seq 1 "$INSERTERS"); do
	(
		for r in $(seq 1 "$ROUNDS"); do
			psql_db -c "INSERT INTO dldc_t VALUES ('row', $w, $r), ('gone', $w, $r)" 2>&1
			psql_db -c "DELETE FROM dldc_t WHERE kind = 'gone' AND w = $w AND k = $r" 2>&1
		done
	) > "$WORK/inserter_$w.out" &
done
wait

failures=0
errors=$(cat "$WORK"/*.out)
if [ -n "$errors" ]; then
	echo "not ok - every statement succeeds: $errors"
	failures=$((failures + 1))
else
	echo "ok - every statement succeeds"
fi

expected=$(echo "0|$((UPDATERS * ROUNDS))"; for w in $(seq 1 "$UPDATERS"); do echo "$w|$ROUNDS"; done)
got=$(psql_db -c "SELECT w, k FROM dldc_t WHERE kind = 'counter' ORDER BY w")
if [ "$got" = "$expected" ]; then
	echo "ok - no UPDATE is lost"
else
	echo "not ok - no UPDATE is lost: expected [$expected], got [$got]"
	failures=$((failures + 1))
fi

expected="$((INSERTERS * ROUNDS))|$((INSERTERS * ROUNDS))|0"
got=$(psql_db -c "SELECT count(*) FILTER (WHERE kind = 'row'),
						 count(DISTINCT (w, k)) FILTER (WHERE kind = 'row'),
						 count(*) FILTER (WHERE kind = 'gone') FROM dldc_t")
if [ "$got" = "$expected" ]; then
	echo "ok - every inserted row is there once, every deleted one gone"
else
	echo "not ok - every inserted row is there once, every deleted one gone: expected [$expected], got [$got]"
	failures=$((failures + 1))
fi

check() {
	if [ "$2" = "$3" ]; then
		echo "ok - $1"
	else
		echo "not ok - $1: expected [$2], got [$3]"
		failures=$((failures + 1))
	fi
}

# A session that goes on after an error and prints what it prints, an error
# without the line it came from or its detail.
session() {
	psql -X -q -At -v ON_ERROR_STOP=0 -d "$DB" 2>&1 |
		sed -e 's/^psql:[^:]*:[0-9]*: //' | grep -v -e '^DETAIL' -e '^$'
}

# A table of ten rows, made anew for each case.
fresh() {
	psql_db -c "SET client_min_messages = warning" -c "DROP TABLE IF EXISTS dldc_iso" \
		-c "CREATE TABLE dldc_iso (id int, v text) USING iceberg
			WITH (catalog = 'dldc_cat', volume = 'dldc_vol', purge_on_drop = true)" \
		-c "INSERT INTO dldc_iso SELECT i, 'row ' || i FROM generate_series(1, 10) i" \
		> /dev/null
}

# Another session inserts a row and commits after the transaction's first
# statement took its snapshot; the transaction then deletes that row.
fresh
out=$(session <<EOF
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT count(*) FROM dldc_iso;
\! psql -X -q -d $DB -c "INSERT INTO dldc_iso VALUES (999, 'late')"
SELECT count(*) FROM dldc_iso;
DELETE FROM dldc_iso WHERE id = 999;
\echo :SQLSTATE
ROLLBACK;
SELECT count(*) FROM dldc_iso WHERE id = 999;
EOF
)
check "REPEATABLE READ: deleting a row committed after the snapshot is a serialization failure" \
	"10
10
ERROR:  iceberg table \"dldc_iso\" was changed by a concurrent transaction
40001
1" "$out"

fresh
out=$(session <<EOF
BEGIN ISOLATION LEVEL READ COMMITTED;
SELECT count(*) FROM dldc_iso;
\! psql -X -q -d $DB -c "INSERT INTO dldc_iso VALUES (999, 'late')"
SELECT count(*) FROM dldc_iso;
DELETE FROM dldc_iso WHERE id = 999;
\echo :ROW_COUNT
COMMIT;
SELECT count(*) FROM dldc_iso WHERE id = 999;
EOF
)
check "READ COMMITTED: a row committed by another session is read and deleted" \
	"10
11
1
0" "$out"

fresh
out=$(session <<EOF
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT count(*) FROM dldc_iso;
\! psql -X -q -d $DB -c "INSERT INTO dldc_iso VALUES (998, 'theirs')"
INSERT INTO dldc_iso VALUES (997, 'mine');
SELECT count(*) FROM dldc_iso;
COMMIT;
SELECT count(*), count(*) FILTER (WHERE id IN (997, 998)) FROM dldc_iso;
EOF
)
check "REPEATABLE READ: an INSERT commits after another session's commit" \
	"10
11
12|2" "$out"

# Whether another backend is waiting for a lock, within a minute.  The
# activity snapshot is per transaction, so it is cleared on every look.
psql_db > /dev/null <<'EOF' || exit 1
CREATE FUNCTION dldc_wait_for_waiter() RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  FOR i IN 1..6000 LOOP
    PERFORM pg_stat_clear_snapshot();
    IF EXISTS (SELECT 1 FROM pg_stat_activity
               WHERE datname = current_database() AND wait_event_type = 'Lock'
                 AND pid <> pg_backend_pid()) THEN
      RETURN true;
    END IF;
    PERFORM pg_sleep(0.01);
  END LOOP;
  RETURN false;
END
$$;
EOF

# Wait, for at most a minute, until a backend of this database is running
# the query $1.
wait_for_query() {
	for _ in $(seq 1 600); do
		n=$(psql_db -c "SELECT count(*) FROM pg_stat_activity
		                WHERE datname = current_database()
		                  AND state = 'active' AND query LIKE '%$1%'
		                  AND pid <> pg_backend_pid()")
		[ "$n" = "1" ] && return 0
		sleep 0.1
	done
	return 1
}

# A DELETE at level $1 waits for the version's lock, which a session holds
# that moved the table's pointer -- to the same metadata file: what matters is
# that a version was committed while the DELETE waited -- and commits once it
# sees the DELETE waiting.  Prints what the DELETE's session printed, then
# anything the other one did.
wait_for_mover() {
	psql -X -q -At -d "$DB" > "$WORK/mover.out" 2>&1 <<'EOF2' &
BEGIN;
SELECT datalake_builtin_swap('dldc_iso', h, h)
FROM (SELECT metadata_location AS h FROM iceberg_builtin_heads()
	  WHERE relid = 'dldc_iso'::regclass) s;
SELECT CASE WHEN dldc_wait_for_waiter() THEN '' ELSE 'the DELETE never waited' END;
COMMIT;
EOF2
	mover=$!
	wait_for_query dldc_wait_for_waiter || echo "the pointer was never moved"
	session <<EOF2
BEGIN ISOLATION LEVEL $1;
DELETE FROM dldc_iso WHERE id = 2;
\echo :SQLSTATE
COMMIT;
SELECT count(*) FROM dldc_iso WHERE id = 2;
EOF2
	wait "$mover"
	grep -v '^$' "$WORK/mover.out"
}

fresh
check "REPEATABLE READ: a version committed while the DELETE waited is a serialization failure" \
	"ERROR:  iceberg table \"dldc_iso\" was changed by a concurrent transaction
40001
1" "$(wait_for_mover 'REPEATABLE READ')"
fresh
check "READ COMMITTED: the DELETE that waited goes on with the version committed" \
	"00000
0" "$(wait_for_mover 'READ COMMITTED')"

psql_db -c "DROP TABLE dldc_t, dldc_iso" > /dev/null
dropdb "$DB"
if [ "$failures" -ne 0 ]; then
	echo "# $failures of the concurrent DML checks failed (global deadlock detector $gdd)"
	exit 1
fi
echo "# all concurrent DML checks passed (global deadlock detector $gdd)"
