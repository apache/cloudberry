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
# insert_concurrent.sh -- sessions INSERT into one Builtin table at once.
#
# Each INSERT commits a version of its own, made from the table's current one.
# A writer waits for the one before it to end its transaction and appends to
# what that one committed, so every INSERT succeeds and every row is there
# once.  A script because it takes sessions running at the same time, which
# nothing pg_regress runs can do here (see iceberg_am/builtin_concurrent.sh).
#
# Runs against the cluster the environment names (PGHOST, PGPORT, ...), in a
# database of its own that it creates and drops, with the agent and the S3
# service DATALAKE_TEST_AGENT_ENDPOINT and DATALAKE_TEST_S3_* name.

set -u

DB=datalake_insert_concurrent
WRITERS=${WRITERS:-6}
ROWS=${ROWS:-8}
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
SELECT format('ALTER DATABASE %I SET datalake_fdw.agent_address = %L',
			  current_database(), :'endpoint') \gexec
SELECT format('s3://%s/datalake_insert_concurrent/%s', :'bucket',
			  to_char(clock_timestamp(), 'YYYYMMDDHH24MISSUS')) AS base \gset
CREATE SERVER dlic_vol FOREIGN DATA WRAPPER iceberg_volume_fdw
  OPTIONS (base_path :'base', endpoint :'s3_endpoint', region :'region',
		   path_style_access :'path_style');
CREATE USER MAPPING FOR CURRENT_USER SERVER dlic_vol
  OPTIONS (access_key_id :'access_key', secret_access_key :'secret_key');
CREATE SERVER dlic_cat FOREIGN DATA WRAPPER iceberg_catalog_fdw
  OPTIONS (type 'builtin');
EOF
psql_db -c "CREATE TABLE dlic_t (w int, k int) USING iceberg
			WITH (catalog = 'dlic_cat', volume = 'dlic_vol', purge_on_drop = true)" || exit 1

for w in $(seq 1 "$WRITERS"); do
	(
		for k in $(seq 1 "$ROWS"); do
			psql_db -c "INSERT INTO dlic_t VALUES ($w, $k)" 2>&1
		done
	) > "$WORK/writer_$w.out" &
done
wait

failures=0
errors=$(cat "$WORK"/writer_*.out)
if [ -n "$errors" ]; then
	echo "not ok - every INSERT succeeds: $errors"
	failures=$((failures + 1))
else
	echo "ok - every INSERT succeeds"
fi

expected="$((WRITERS * ROWS))|$((WRITERS * ROWS))"
got=$(psql_db -c "SELECT count(*), count(DISTINCT (w, k)) FROM dlic_t")
if [ "$got" = "$expected" ]; then
	echo "ok - every row is there, once"
else
	echo "not ok - every row is there, once: expected [$expected], got [$got]"
	failures=$((failures + 1))
fi

psql_db -c "DROP TABLE dlic_t" > /dev/null
dropdb "$DB"
if [ "$failures" -ne 0 ]; then
	echo "# $failures of the concurrent INSERT checks failed"
	exit 1
fi
echo "# all concurrent INSERT checks passed"
