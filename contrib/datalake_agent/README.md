<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# datalake_agent

`datalake_agent` is the Java service behind `datalake_fdw`'s metadata engine:
the extension reaches it over gRPC for the metadata of its Iceberg tables.
The two sides agree on the contract in `proto/`; `proto/README.md` describes
it, including the version handshake and the error model, and this document
does not repeat them.  An RPC this agent does not carry answers
`UNIMPLEMENTED`, naming the RPC.

The agent normally runs on the database's host and listens on a Unix socket,
by default `/tmp/.s.cloudberry-datalake-agent`; an agent on another host is
reached over TCP with TLS.  It keeps nothing about a table, a
catalog or the storage under it: that travels in each request, from the
options of the foreign server and user mapping it came from, so one agent
serves every database on its host.

## Requirements

- To build: a JDK, Java 17 or later, and Maven.  The first build downloads
  the dependencies, `protoc` and the gRPC Java generator from Maven Central.
  The build also compiles `contrib/datalake_fdw/src/meta/fragment.proto`, so
  it runs inside a full source tree.
- To run: a Java runtime, 17 or later, started as `java` from the `PATH`.
  When `$GPHOME/ext/jdk/bin/java` is executable, `cloudberry-env.sh` sets
  `JAVA_HOME` to `$GPHOME/ext/jdk` and puts its `bin` first on the `PATH`;
  otherwise it leaves both as they were.  So either a Java installed on the
  system or one unpacked into `$GPHOME/ext/jdk` works.
- A Unix socket needs Netty's native transport, which the build includes for
  Linux (epoll) and macOS (kqueue) on x86_64 and aarch64.

The database's own build neither builds nor installs the agent.

## Building

```sh
cd contrib/datalake_agent
mvn -B verify                  # build and run every test
mvn -B package -DskipTests     # build only
```

Either produces `target/datalake-agent-<version>.jar` and, beside it,
`target/lib/` with the jars it depends on.  The jar's manifest names its main
class and those dependencies as `lib/*.jar`, so it runs as `java -jar` as long
as `lib/` stays next to it.  Nothing generated from the protos is committed;
the build generates the Java classes each time.

## Running

Started by hand, from `contrib/datalake_agent`, with its own log directory
and socket:

```sh
mkdir -p -m 700 "$HOME/dlagent"
java -jar target/datalake-agent-1.0.0-SNAPSHOT.jar \
    --logging.file.path="$HOME/dlagent/log" \
    --dlagent.transport.uds.path="$HOME/dlagent/agent.sock"
```

Without `--logging.file.path` the log directory defaults to
`$COORDINATOR_DATA_DIRECTORY/log`.  With neither, the agent refuses to start:
it prints

```
datalake agent: no log directory: pass --logging.file.path=DIR, or set COORDINATOR_DATA_DIRECTORY
```

and exits 1.  The log directory is created if it does not exist; the
socket's directory must already exist.

Once it is ready the agent logs `SERVING <n> ms after JVM start`.  The log
goes to that file, not to the console; a problem found before logging is set
up, such as the missing log directory, is printed to standard error.

## Configuration

Settings are flat `key=value` pairs from three sources; a later one wins:

1. `application.properties`, packaged in the jar, which lists every key the
   environment can set and its default;
2. the environment;
3. `--key=value` arguments (`--key` alone means `true`).

Keys are matched ignoring case and the characters `.`, `-` and `_`, so
`DLAGENT_GRPC_PORT=3890` in the environment sets `dlagent.grpc.port`.  An
environment variable counts only if it names a key of
`application.properties`; a key not listed there, such as `parent.pid`, can
be set only by an argument.  An argument that names no setting is ignored.
A value may hold `${name}` or `${name:default}`, resolved against the other
settings and then the environment; the text after the colon is a literal.

The settings describe the process only.  They are checked once at startup;
an invalid one is logged as `refusing to start: ...` and the agent exits 1.

| Key | Default | Meaning |
|---|---|---|
| `logging.file.path` | `${COORDINATOR_DATA_DIRECTORY}/log` | The directory the log files are written to. |
| `logging.config` | `classpath:log4j2-dlagent.xml` | The Log4j 2 configuration.  `classpath:` names a resource in the jar; anything else is given to Log4j as the location of its configuration file. |
| `dlagent.log.level` | `info` | The level of the agent's own loggers; every other logger stays at INFO. |
| `parent.pid` | unset | The pid of the process that started the agent; see "Parent-process watchdog".  An argument only. |
| `dlagent.transport.mode` | `uds` | `uds` for a Unix socket, `tcp` for TCP with TLS. |
| `dlagent.transport.uds.path` | `/tmp/.s.cloudberry-datalake-agent` | The socket.  Must be absolute, in a directory that exists. |
| `dlagent.transport.uds.permissions` | `rw-rw----` | The mode the socket file is given once it is bound, as nine characters. |
| `dlagent.grpc.address` | `127.0.0.1` | TCP: the address to listen on. |
| `dlagent.grpc.port` | `3889` | TCP: the port to listen on. |
| `dlagent.transport.tcp.tls-cert-chain` | empty | TCP: the PEM certificate chain.  Required for TCP. |
| `dlagent.transport.tcp.tls-private-key` | empty | TCP: the PEM private key.  Required for TCP. |
| `dlagent.transport.tcp.bearer-token-file` | empty | TCP: the file of accepted bearer tokens.  Required for TCP. |
| `dlagent.rpc_max_message_size` | `64` | The largest request message accepted, in megabytes, from 1 to 2047. |
| `dlagent.grpc.handler-threads` | `200` | The most calls served at once.  A call beyond it waits for a thread; health checks share the same threads. |
| `dlagent.services.catalog-management-enabled` | `false` | Serve `CatalogManagementService`, which creates and lists catalogs and namespaces.  It is administration rather than part of a table operation, so it is not registered unless asked for. |
| `dlagent.metrics.enabled` | `false` | Serve metrics; see "Metrics". |
| `dlagent.metrics.host` | `127.0.0.1` | The metrics listener's address.  Must be a loopback address. |
| `dlagent.metrics.port` | `9090` | The metrics listener's port. |

## Transport and security

By default the agent listens on a Unix socket.  The socket's file mode is its
access control: whoever can open the socket can use the agent, and no token
is asked for.  The mode is applied just after the socket is bound, and until
then the socket has the mode the umask gives it, so on a host shared with
other users put the socket in a private directory of the user the agent
runs as, as in the example above.  At startup a socket left behind by an
agent that died is removed; a socket another process still listens on, a
path owned by another user, and anything that is not a socket are refused.
The socket is removed when the agent stops.

Next to the socket the agent keeps a lock file, the socket's path with
`.lock` added, which it creates with mode `rw-------` and holds locked from
before it checks the socket until after it has removed it.  So one agent at
a time owns a socket path: another agent started on the same path, at the
same moment or while the first runs, finds the lock held and refuses to
start, naming the lock file, without touching the socket.  The lock is the
operating system's, so it goes away with the process, however the process
ends.  The file itself stays behind when the agent stops, and the next
agent uses it again; it is harmless, and deleting it while an agent runs
would let a second one start.  A lock path owned by another user, or one
that is not a regular file, is refused.

TCP is for an agent on another host, and is only accepted with TLS and a
bearer token: there is no plaintext TCP, and no TCP without a token.  A
client sends `authorization: Bearer <token>` with every call, health checks
included; a call without an accepted token is answered `UNAUTHENTICATED`.

The token file holds one token per line: the current one and, optionally,
the previous one.  It must be a regular file with mode 0600 exactly, or the
agent refuses to start.  It is read again whenever its size, modification
time or inode changes, so a token is rotated without restarting either side:
add the new token as the first line, move the clients to it, then remove the
old line.  If the file later disappears or its mode changes, every call is
refused with `UNAVAILABLE` until it is fixed.

The extension's side of this is set in `datalake_fdw.agent_address`
(`unix:///path` for a socket, by default
`unix:///tmp/.s.cloudberry-datalake-agent`, or `host:port` for TCP),
`datalake_fdw.agent_token_file` and `datalake_fdw.agent_tls_ca_file`; see
"The metadata agent" in `contrib/datalake_fdw/README.md`.

## Readiness, health and shutdown

Startup has two steps.  First every service is built and registered and the
endpoint is bound, with health answering `NOT_SERVING`.  Then the agent
becomes ready: the parent-process watchdog starts, if there is a parent pid,
and health turns to `SERVING`.  Until then, and again once shutdown begins,
any call other than a health check is refused with `UNAVAILABLE` and the
description `dlagent is not ready`, without reaching a service; a client may
send it again, since it did not run.

The agent serves the standard `grpc.health.v1.Health` service.  It answers
for the empty service name, for
`cloudberry.datalake.v1.IcebergCatalogService`, and for
`cloudberry.datalake.v1.CatalogManagementService`, which stays
`NOT_SERVING` unless that service is enabled.  A health check needs no client
version and carries the agent's contract versions in its response metadata,
so a client can check them before anything else.  The contract version the
agent speaks and the oldest client version it serves are set in `pom.xml`
(`dlagent.contract-version`, `dlagent.min-client-version`).

Calls, health checks included, run on at most `dlagent.grpc.handler-threads`
threads.  When every thread is busy, a new call waits for one in a queue
with no length limit; it is not refused, because the extension does not send
a refused call again.  So when storage stops answering and its calls hold
every thread, health checks wait too, and the queue grows for as long as
calls keep arriving.  A call whose deadline passes or whose client cancels it
while it waits ends for the client at that moment, with `DEADLINE_EXCEEDED`
or `CANCELLED`, but keeps its place in the queue; when it reaches a thread it
is dropped, and the work it asked for is not done.

When the JVM shuts down, on SIGTERM for example, health goes back to
`NOT_SERVING` and new calls are refused; calls in flight get 5 seconds to
finish, and the rest are cancelled.

The agent exits with status 1 when it cannot start: its configuration cannot
be read, it has no log directory, a setting is invalid, or the endpoint
cannot be bound.  It exits with status 0 when the watchdog finds its parent
gone.  Otherwise it runs until it is signalled.

## Logging

The agent writes one file a day, `dlagent-YYYY-MM-DD.log`, into
`logging.file.path`.  Each line has the time with its zone, the level, the
pid, the thread and the logger before the message.  `dlagent.log.level` sets
the level of the agent's own loggers (`org.apache.cloudberry.dlagent`);
Netty, gRPC (through `java.util.logging`, which the agent routes into
Log4j) and every other library stay at INFO.  At DEBUG the agent logs each
call as it starts, each request message with its credentials redacted, and
each call's end.  A system property given on the `java` command line
(`-DLOG_PATH`, `-Ddlagent.log.level`, `-Dlog4j2.configurationFile`) wins
over the corresponding setting.

A call that fails leaves one line at INFO, `call failed; correlation_id=...`,
with the correlation id its client was given, the RPC, the gRPC status
code, the business code, the error type and the message, so the id a client
reports finds the call and what it was told.  The line carries the
failure's stack trace only at DEBUG.  An unexpected exception is logged at
ERROR with its stack trace instead, and a client refused for its version at
WARN.  Refusals a client can repeat at any rate are left out: no bearer
token or a wrong one, `dlagent is not ready`, and a failed health check.
The correlation id of these finds them only at DEBUG, in the lines that log
each call's start and end.  A bearer token file the agent cannot read is
logged at ERROR, with the correlation id, for each call it refuses.

Every event passes through a credential-scrubbing rewrite policy before it is
written, whoever logged it.  It replaces with `[REDACTED]` the values of
`StorageConfig.credentials` and of credential options found in the request
being served, the bearer tokens, and, by pattern, `name=value` pairs whose
name looks like a credential, user information in a URI, and `Bearer`
authorization values.  The messages of errors returned to a client are
scrubbed the same way, and an unexpected exception reaches the client only
as a generic `INTERNAL` error with a correlation id that finds it in the log.
A configuration given in `logging.config` has to route events through the
same `CredentialScrubbingPolicy` rewrite to keep this.

## Metrics

Off by default.  With `dlagent.metrics.enabled=true` the agent serves
Prometheus text format at `/metrics` on `dlagent.metrics.host` and
`dlagent.metrics.port`, over plain HTTP without authentication, which is why
the host must be a loopback address.  It reports
`dlagent_rpc_requests_total` and `dlagent_rpc_duration_seconds` by method and
status code, refused calls included, and the JVM gauges
`jvm_memory_used_bytes`, `jvm_threads_live_threads` and
`jvm_gc_collection_seconds`.

## Parent-process watchdog

The agent is to be started and supervised by the datalake proxy, a background
worker that is not in the tree yet.  That worker will pass its own pid as
`--parent.pid`.  Once the agent is ready it then checks every second, and
exits with status 0 when `/proc/<pid>` has gone or when that pid's command
line no longer contains `datalake proxy`, the pid having been reused.  This
keeps a dead worker from leaving agents behind.

An agent started by hand has no parent pid.  The watchdog then does nothing,
and the agent logs that it is disabled and runs until it is signalled.  Do not
pass `--parent.pid` by hand: a process that is not the datalake proxy counts
as gone.  The watchdog reads `/proc`, so it works on Linux only.

## Tests

`mvn -B verify` runs, with no external service:

- unit tests of the configuration, the contract version rules, the option
  mapping, credential scrubbing, metrics, the watchdog and the logging setup;
- gRPC tests in-process, over a Unix socket, and over TCP with TLS, using
  gRPC's test certificates;
- tests that start the agent in a JVM of its own: cold start to `SERVING`
  within 1.5 s, logging into the given directory, the refusals at startup,
  credentials kept out of a DEBUG log, and the watchdog (skipped where there
  is no `/proc`);
- the module's Apache RAT license check.

On a machine slower than a CI runner,
`mvn -B verify -Ddlagent.test.serving-budget-ms=3000` raises the cold start
budget.  The `datalake agent` workflow (`.github/workflows/datalake-agent.yml`)
runs `mvn -B verify` on Java 17, and checks that both the C++ and the Java
gRPC generators accept the protos.
