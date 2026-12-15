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
# builtin_concurrent.sh -- two writers move the same Builtin table's pointer
# from the same base.
#
# Each reads the HEAD as its base and swaps it for its own version, the way a
# write commits.  While the first holds the row the second waits; when the
# first commits, the second finds its base gone and is refused, so neither
# write is lost.  When the first rolls back, the second goes ahead.
#
# A script because it takes two sessions, one held open across the other's
# statement, and nothing pg_regress runs can do that here: Cloudberry's
# pg_isolation_regress runs its sessions in utility mode, where lake tables
# are refused, and its dblink has no asynchronous calls.  The order is the
# same on every run: the second starts only once the first has swapped, and
# the first ends its transaction only once it sees the second waiting.
#
# Runs against the cluster the environment names (PGHOST, PGPORT, ...), in a
# database of its own that it creates and drops.  Needs the stub engine, like
# the rest of this directory.

set -u

DB=datalake_builtin_concurrent
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

failures=0
psql_db() { psql -X -q -v ON_ERROR_STOP=1 -At -d "$DB" "$@"; }

check() {
	if [ "$2" = "$3" ]; then
		echo "ok - $1"
	else
		echo "not ok - $1: expected [$2], got [$3]"
		failures=$((failures + 1))
	fi
}

head_now() { psql_db -c "SELECT dlbc_head()"; }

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

# One round: the first swaps in $1, waits for the second to wait on it, and
# ends with $3; the second swaps in $2.  Prints the second's output, and a
# line of its own if the second never waited.
race() {
	psql -X -q -At -d "$DB" > "$WORK/first.out" 2>&1 <<EOF2 &
BEGIN;
SELECT dlbc_write('$1');
SELECT CASE WHEN dlbc_wait_for_waiter() THEN '' ELSE 'the second writer never waited' END;
$3;
EOF2
	first=$!
	if ! wait_for_query dlbc_wait_for_waiter; then
		echo "the first writer never swapped"
	fi
	psql -X -q -At -d "$DB" -c "SELECT dlbc_write('$2')" > "$WORK/second.out" 2>&1 &
	second=$!
	wait "$first" "$second"
	grep -v '^$' "$WORK/first.out"
	sed -e 's/^psql:[^:]*:[0-9]*: //' "$WORK/second.out"
}

dropdb --if-exists "$DB" 2>/dev/null && createdb "$DB" || exit 1
psql_db <<'EOF' > /dev/null || exit 1
SET client_min_messages = warning;
CREATE EXTENSION datalake_fdw;
CREATE EXTENSION datalake_fdw_test;
CREATE SERVER dlbc_cat FOREIGN DATA WRAPPER iceberg_catalog_fdw
  OPTIONS (type 'builtin');
CREATE SERVER dlbc_vol FOREIGN DATA WRAPPER iceberg_volume_fdw
  OPTIONS (base_path 's3://dlbc-bucket/prefix');
CREATE TABLE dlbc_t (a int)
  USING iceberg WITH (catalog = 'dlbc_cat', volume = 'dlbc_vol');
-- A write's commit: whatever is current is the base.
CREATE FUNCTION dlbc_write(next text) RETURNS void LANGUAGE sql AS $$
  SELECT datalake_builtin_swap('dlbc_t',
    (SELECT metadata_location FROM iceberg_builtin_heads()
     WHERE relid = 'dlbc_t'::regclass), next)
$$;
CREATE FUNCTION dlbc_head() RETURNS text LANGUAGE sql AS $$
  SELECT metadata_location FROM iceberg_builtin_heads()
  WHERE relid = 'dlbc_t'::regclass
$$;
-- Whether another backend is waiting for a lock, within a minute.  The
-- activity snapshot is per transaction, so it is cleared on every look.
CREATE FUNCTION dlbc_wait_for_waiter() RETURNS boolean LANGUAGE plpgsql AS $$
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
SELECT dlbc_write('s3://dlbc-bucket/v0.metadata.json');
EOF

# The first commits: the second, which waited, is refused.
out=$(race s3://dlbc-bucket/v1.metadata.json s3://dlbc-bucket/v2.metadata.json COMMIT)
check "the second writer is refused once the first commits" \
	'ERROR:  iceberg table "dlbc_t" was changed by a concurrent transaction' \
	"$(echo "$out" | grep -v -e '^DETAIL' -e '^CONTEXT')"
check "the first writer's version is the HEAD" \
	s3://dlbc-bucket/v1.metadata.json "$(head_now)"

# The first rolls back: the second, which waited, goes ahead.
out=$(race s3://dlbc-bucket/v3.metadata.json s3://dlbc-bucket/v4.metadata.json ROLLBACK)
check "the second writer goes ahead once the first rolls back" "" "$out"
check "the second writer's version is the HEAD" \
	s3://dlbc-bucket/v4.metadata.json "$(head_now)"

# One after the other: the second starts from the first's version.
psql_db -c "SELECT dlbc_write('s3://dlbc-bucket/v5.metadata.json')" > /dev/null
psql_db -c "SELECT dlbc_write('s3://dlbc-bucket/v6.metadata.json')" > /dev/null
check "writers one after the other both succeed" \
	s3://dlbc-bucket/v6.metadata.json "$(head_now)"

dropdb "$DB"
if [ "$failures" -ne 0 ]; then
	echo "# $failures of the builtin concurrency checks failed"
	exit 1
fi
echo "# all builtin concurrency checks passed"
