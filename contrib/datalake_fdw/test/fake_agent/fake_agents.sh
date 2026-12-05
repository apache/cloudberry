#!/usr/bin/env bash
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
# contrib/datalake_fdw/test/fake_agent/fake_agents.sh
#
# TEST ONLY.  Starts and stops the test agents the agent engine's regression
# cases talk to, one per behaviour, each on a socket of its own under
# $FAKE_AGENT_RUN_DIR, which the cases name directly.  The server connects to
# them, so they run as the user that runs make, which for an installcheck has
# to be the user the cluster runs as.
#
#   fake_agents.sh start PATH/TO/fake_agent
#   fake_agents.sh stop

set -euo pipefail

run_dir=${FAKE_AGENT_RUN_DIR:-/tmp/dl_fake_agent}
tcp_port=${FAKE_AGENT_TCP_PORT:-39151}

start_one() {
	local name=$1
	shift
	"$agent" "$@" > "$run_dir/$name.log" 2>&1 &
	echo $! >> "$run_dir/pids"
}

wait_for() {
	local i
	for i in $(seq 1 100); do
		if grep -q 'listening on' "$run_dir/$1.log" 2>/dev/null; then
			return 0
		fi
		sleep 0.1
	done
	echo "fake_agents.sh: test agent \"$1\" did not start:" >&2
	cat "$run_dir/$1.log" >&2 || true
	exit 1
}

case "${1:-}" in
start)
	agent=${2:?the fake_agent binary}
	"$0" stop || true
	mkdir -p "$run_dir"
	chmod 0700 "$run_dir"
	: > "$run_dir/pids"

	# What TCP needs: a certificate for 127.0.0.1, which is also the client's
	# CA file, and token files -- the right one, a wrong one, and the right one
	# readable by everyone, which the client must refuse to use.
	openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=localhost \
		-addext 'subjectAltName=IP:127.0.0.1,DNS:localhost' \
		-keyout "$run_dir/key.pem" -out "$run_dir/cert.pem" > /dev/null 2>&1
	umask 077
	echo 'fake-agent-token-6c1f' > "$run_dir/token"
	echo 'not-the-token' > "$run_dir/token_wrong"
	cp "$run_dir/token" "$run_dir/token_open"
	chmod 0644 "$run_dir/token_open"

	start_one main --socket="$run_dir/main.sock"
	start_one unimplemented --socket="$run_dir/unimplemented.sock" --unimplemented
	start_one no_health_versions --socket="$run_dir/no_health_versions.sock" \
		--no-health-versions
	start_one newer_minimum --socket="$run_dir/newer_minimum.sock" \
		--server-version=1.4.0 --min-client-version=1.4.0
	start_one major2 --socket="$run_dir/major2.sock" \
		--server-version=2.0.0 --min-client-version=2.0.0
	start_one older_server --socket="$run_dir/older_server.sock" \
		--server-version=0.9.0 --min-client-version=0.9.0
	# Refuses on its side.  Its health answer carries no versions, so the
	# client cannot refuse first and the agent's own refusal is what comes back.
	start_one refuses_client --socket="$run_dir/refuses_client.sock" \
		--refuse-client --no-health-versions \
		--server-version=1.3.0 --min-client-version=1.3.0
	start_one not_serving --socket="$run_dir/not_serving.sock" --not-serving
	# Still starting: health finds it NOT_SERVING twice, or its readiness gate
	# refuses two business calls, or the gate never opens.
	start_one starting --socket="$run_dir/starting.sock" --not-serving-checks=2
	start_one gate --socket="$run_dir/gate.sock" --not-ready-calls=2
	start_one gate_closed --socket="$run_dir/gate_closed.sock" \
		--not-ready-calls=1000000
	start_one tcp --tcp="127.0.0.1:$tcp_port" --tls-cert="$run_dir/cert.pem" \
		--tls-key="$run_dir/key.pem" --token-file="$run_dir/token"

	for name in main unimplemented no_health_versions newer_minimum major2 \
		older_server refuses_client not_serving starting gate gate_closed tcp; do
		wait_for "$name"
	done
	;;
stop)
	if [ -f "$run_dir/pids" ]; then
		while read -r pid; do
			kill "$pid" 2> /dev/null || true
		done < "$run_dir/pids"
		rm -f "$run_dir/pids"
	fi
	;;
*)
	echo "usage: $0 start PATH/TO/fake_agent | stop" >&2
	exit 2
	;;
esac
