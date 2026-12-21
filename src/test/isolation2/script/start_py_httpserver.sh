#!/bin/bash
# Start a python http server on port $1 in the background, and write its PID
# to the file $2.  If $2 names a server left behind by an earlier run, stop
# that one first.
set -u

port=${1:?port is required}
pid_file=${2:?PID file is required}

if [ -s "$pid_file" ]; then
    old_pid=$(cat "$pid_file")
    # The PID may belong to another process by now; stop it only if it is
    # still a python http server.
    if ps -p "$old_pid" -o args= 2>/dev/null | grep -q -e http.server -e SimpleHTTPServer; then
        kill "$old_pid"
    fi
    rm -f "$pid_file"
fi

if command -v python3 > /dev/null; then
    python3 -m http.server "$port" > /dev/null 2>&1 &
elif command -v python2 > /dev/null; then
    python2 -m SimpleHTTPServer "$port" > /dev/null 2>&1 &
else
    echo "no python found"
    exit 1
fi

server_pid=$!
if ! echo "$server_pid" > "$pid_file"; then
    kill "$server_pid"
    exit 1
fi
echo "started a http server"
exit 0
