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

and exits 1.  The log directory is created if it does not exist, and the
agent opens the day's log file there before it starts.  If the path is not a
directory, the directory cannot be created or lacks write and search
permission (a new file is created there every day), or the day's file is not
a regular file it can open, the agent refuses to start in the same way,
naming the directory.  These checks are made for the shipped Log4j
configuration only.  A configuration of your own in `logging.config` decides
where it writes; the agent still needs a log directory named, as above, but
does not look at it.  The socket's directory must already exist.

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
be set only by an argument.  An argument that names no setting is refused,
and the agent does not start: a misspelt name would otherwise leave the
packaged value in force without a word.  A boolean setting takes `true` or
`false` and nothing else.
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
| `dlagent.transport.tcp.tls-private-key` | empty | TCP: the PEM private key.  Required for TCP.  As PostgreSQL requires of `ssl_key_file`: if the agent's user owns it, mode 0600 or less; if root owns it, 0640 or less. |
| `dlagent.transport.tcp.bearer-token-file` | empty | TCP: the file of accepted bearer tokens.  Required for TCP. |
| `dlagent.rpc_max_message_size` | `64` | The largest request message accepted, in megabytes, from 1 to 2047. |
| `dlagent.grpc.handler-threads` | `200` | The most calls served at once.  A call beyond it waits for a thread; health checks share the same threads. |
| `dlagent.services.catalog-management-enabled` | `false` | Serve `CatalogManagementService`, which creates and lists catalogs and namespaces.  It is administration rather than part of a table operation, so it is not registered unless asked for. |
| `dlagent.metrics.enabled` | `false` | Serve metrics; see "Metrics". |
| `dlagent.metrics.host` | `127.0.0.1` | The metrics listener's address.  Must be a loopback address. |
| `dlagent.metrics.port` | `9090` | The metrics listener's port. |

## Storage credentials

The keys a table's files are read and written with are not settings of the
agent: each request carries its volume's in `StorageConfig.credentials`, from
the user mapping it came from, and the agent keeps one S3 client per distinct
set of keys, so a request never uses keys another request sent.  A request
that carries no keys is served on the AWS SDK's default credentials chain,
that is with whatever the agent's host grants -- environment variables, a
shared credentials file, a web identity token, an instance profile.  That is
what `datalake_fdw`'s own S3 client does for a volume with no user mapping
(see "Where credentials come from" in `contrib/datalake_fdw/README.md`), and
it is how an instance profile is meant to be used; there is no setting that
turns it off, so the host's own grants are reachable by whoever can call the
agent.  Where nothing yields a key, the call is answered `PERMISSION_DENIED`.
On a host that is not on EC2, set `AWS_EC2_METADATA_DISABLED=true` in the
agent's environment, as for the database, so that the chain does not wait
for the instance metadata service to time out.

A purge (`DropTable` with `purge`) needs keys that can write in the table's
`metadata/`, not only read and delete: once the data files are deleted it
writes a small marker there, so that a purge stopped part-way finishes when
sent again (`proto/README.md`).  With keys that cannot write, it deletes the
data files and then stops at the marker each time it is sent, until they can.

## Transport and security

By default the agent listens on a Unix socket.  The socket's file mode is its
access control: whoever can open the socket can use the agent, and no token
is asked for.  The mode is applied just after the socket is bound, and until
then the socket has the mode the umask gives it, so on a host shared with
other users put the socket in a private directory of the user the agent
runs as, as in the example above.  At startup a socket left behind by an
agent that died, one that refuses a connection, is removed; a socket another
process still listens on, one the agent cannot connect to for another
reason (no permission, say), a path owned by another user, and anything that
is not a socket are refused.  So a socket left behind with a mode that does
not let the agent's user write to it is not removed either: once you are
sure nothing listens on it, remove it by hand.  The socket is removed when
the agent stops.

A known limitation of the default path: it is the same for every cluster on
a host, so a second cluster on the same host needs a socket path of its own,
given to both its agent and its extension.  And like any socket in `/tmp`,
it can be taken by another local user while the agent is not running, and
the agent then refuses to start.  A path in a directory only the cluster's
user can write avoids both.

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
that is not a regular file, is refused.  Owners are compared by uid, so an
agent whose uid has no name, as in many containers, finds its own files
its own.

TCP is for an agent on another host, and is only accepted with TLS and a
bearer token: there is no plaintext TCP, and no TCP without a token.  A
client sends `authorization: Bearer <token>` with every call, health checks
included; a call without an accepted token is answered `UNAUTHENTICATED`.

The token file holds one token per line: the current one and, optionally,
the previous one.  It must be a regular file with mode 0600 exactly, or the
agent refuses to start.  It is read again whenever its size, modification
time or inode changes, so a token is rotated without restarting either side:
add the new token as the first line, move the clients to it, then remove the
old line.  Make each change by writing a new file and renaming it over the
old one: the rename gives a new inode, while a token rewritten in place at
the same length may keep the same modification time and go unnoticed.  If
the file later disappears or its mode changes, every call is refused with
`UNAVAILABLE` until it is fixed.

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
be read, it has no log directory it can write to, a setting or an argument
is invalid, `--parent.pid` is not its parent, or the endpoint cannot be
bound.  It exits with status 0 when the watchdog finds
its parent gone.  Otherwise it runs until it is signalled.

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
same `CredentialScrubbingPolicy` rewrite to keep this.  It should also turn
off Log4j's own shutdown hook (`shutdownHook="disable"`), as the shipped one
does: the agent stops Log4j itself once it has stopped, and with Log4j's hook
running alongside, what goes wrong while the agent stops is not written.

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
worker that is not in the tree yet.  That worker will start the agent's JVM
itself and pass its own pid as `--parent.pid`; the agent refuses to start
if that pid is not its parent, as when a shell that does not `exec` stands
between them.  Once the agent is ready it checks every second, and exits
with status 0 when its parent is no longer that process.  When a process
exits, its children are handed to init or another parent, so the agent's
parent pid changes, and it does not change back, whatever process is later
given the old pid.  This keeps a dead worker from leaving agents behind.
Only the agent's own parent is looked up, through Java's `ProcessHandle`, so
the watchdog does not depend on reading another process's `/proc` entry,
and it works on macOS too.

An agent started by hand has no parent pid.  The watchdog then does nothing,
and the agent logs that it is disabled and runs until it is signalled.

## Tests

`mvn -B verify` runs, with no external service:

- unit tests of the configuration, the contract version rules, the option
  mapping, credential scrubbing, metrics, the watchdog and the logging setup;
- gRPC tests in-process, over a Unix socket, and over TCP with TLS, using
  gRPC's test certificates;
- tests that start the agent in a JVM of its own: cold start to `SERVING`
  within 1.5 s, logging into the given directory, the refusals at startup,
  credentials kept out of a DEBUG log, and the watchdog;
- the module's Apache RAT license check.

On a slower machine, `mvn -B verify -Ddlagent.test.serving-budget-ms=5000`
raises the cold start budget.  The `datalake agent` workflow
(`.github/workflows/datalake-agent.yml`) runs `mvn -B verify` on Java 17,
with that budget, since a shared runner can be slow, and checks that both the C++ and the Java
gRPC generators accept the protos.
