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

# datalake_fdw

Apache Iceberg lake tables as a Cloudberry extension.  This document covers
the storage layer: where a lake table's files live, how the extension is told
to reach them, and how to add a kind of storage it does not know about.

## Volumes

A volume is a foreign server that says where data lives and how to get in.
Every path the extension reads or writes belongs to one.

```sql
CREATE SERVER warehouse
    FOREIGN DATA WRAPPER iceberg_volume_fdw
    OPTIONS (base_path 's3://analytics/warehouse',
             endpoint 'https://s3.eu-central-1.amazonaws.com',
             region 'eu-central-1',
             path_style_access 'false');

CREATE USER MAPPING FOR analyst SERVER warehouse
    OPTIONS (access_key_id 'AKIA...', secret_access_key '...');
```

Server options:

| Option | Meaning |
|---|---|
| `base_path` | Required.  A URI: `s3://bucket/prefix` or `file:///mnt/warehouse`.  Its scheme selects the storage backend, so there is no separate option naming the protocol. |
| `endpoint` | The service to talk to, when it is not AWS.  `http://` selects plain HTTP; anything else is HTTPS. |
| `region` | Defaults to `us-east-1`. |
| `path_style_access` | `true` addresses a bucket as a path, `false` as a host name.  Unset means path style when an `endpoint` is given and host style when it is not, which is what AWS and everything else respectively want. |

User mapping options, all optional: `access_key_id`, `secret_access_key`,
`session_token`, `username`.

### Where credentials come from

In this order, and the first that applies wins:

1. the user mapping for the querying user;
2. the `PUBLIC` user mapping for that server;
3. whatever the host already grants -- environment variables, an instance
   profile, a shared credentials file, a web identity token.

A volume with no user mapping is therefore not a misconfiguration: it is how
an instance profile is meant to be used.  Where none of the three yields a
credential, the request is made unsigned and the service refuses it.

On a host that is not on EC2, the default chain will try the instance metadata
service and wait for it to time out.  Set `AWS_EC2_METADATA_DISABLED=true` in
the server's environment to skip that.

### `file://` volumes

A `file://` volume is a directory, and every segment reads and writes it
directly.  It is only correct if that directory is the *same* directory on
every host -- a network filesystem, or a cluster filesystem.  A path that
happens to exist on each host separately will produce a table whose files
exist in several places and nowhere in full.  Nothing checks this; it is
yours to arrange.

Tables of a Builtin catalog need an S3 volume: `CREATE TABLE` of one on a
`file://` volume is refused, before anything is written to it.

## Building with S3 support

S3 needs the AWS SDK for C++.  No distribution packages it, so unless you are
using an image that already has it, build it once:

```sh
git clone --depth 1 --branch 1.11.844 --recurse-submodules --shallow-submodules \
    https://github.com/aws/aws-sdk-cpp.git
cmake -S aws-sdk-cpp -B aws-sdk-cpp/build -GNinja \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=/opt/datalake \
    -DBUILD_ONLY="s3;sts" -DBUILD_SHARED_LIBS=OFF \
    -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
    -DENABLE_TESTING=OFF -DUSE_OPENSSL=ON
ninja -C aws-sdk-cpp/build install
```

It needs libcurl, OpenSSL and zlib headers, and takes well under a minute to
compile; the clone is the slow part.  1.11.844 is the version this extension
is tested against, and 1.11 is the minimum.

The extension finds it under `/usr/local` or `/opt/datalake`, or wherever
`AWS_SDK_PREFIX` says:

```sh
make USE_PGXS=1 AWS_SDK_PREFIX=/opt/datalake install
```

Without the SDK the extension still builds -- the build says so -- and opening
an `s3://` location then fails with a message telling you to rebuild.  Naming
a prefix that has no SDK in it is an error rather than a silent fallback.

Arrow itself needs no S3 support: this extension does not use Arrow's S3
filesystem, which is just as well, because no RPM of Arrow is built with it.

## The metadata agent

A lake table's metadata -- which snapshot is current, which files make it up
-- lives in an Iceberg catalog, and the extension reaches the catalog through
`datalake_agent`, a service on the same host, over gRPC.  The contract
between the two is `contrib/datalake_agent/proto`.

| Setting | |
|---|---|
| `datalake_fdw.agent_address` | `unix:///path` for the agent's socket on this host -- by default `unix:///tmp/.s.cloudberry-datalake-agent`, where the agent listens unless told otherwise -- or `host:port` for TCP. |
| `datalake_fdw.agent_token_file` | Required for TCP: a file whose first line is the bearer token.  A file readable by group or others is refused. |
| `datalake_fdw.agent_tls_ca_file` | For TCP: the certificate authorities the agent's certificate is checked against.  Empty uses the system's. |
| `datalake_fdw.agent_timeout` | How long each call may take, 30 s by default.  A cancel ends a call at once, whatever this says. |

The first call on a connection asks the agent's health service whether it is
serving and which contract version it speaks, so an agent this client cannot
work with is refused, with both versions named, before anything is sent to
it.  An agent's error is reported with what the agent said about it: its
message, its error class, and its correlation id.  The id finds the call in
the agent's log: at the agent's default level, a line with the call's code
and message, and its stack trace only when the agent logs at DEBUG or the
failure was unexpected.  A few refusals, such as a wrong bearer token, are
not logged at the default level; "Logging" in
`contrib/datalake_agent/README.md` lists them.  While a call is in flight
the backend shows the wait event `Extension`.

Building the client needs gRPC for C++ and protobuf, with `protoc` and
`grpc_cpp_plugin`: `grpc-devel`, `grpc-plugins`, `protobuf-devel` and
`protobuf-compiler` on Rocky and RHEL, from EPEL and CRB.  The stubs are
generated at build time.  Without gRPC the extension still builds -- the build
says so -- and every call to the agent then fails with a message saying why.
`DATALAKE_GRPC=yes` makes a missing gRPC a build error instead.

The regression suite runs the same metadata engine scenarios against the stub
engine and against the agent, and the agent's plumbing -- handshake, versions,
errors, deadline, cancel, an agent that is down, TCP -- against a test agent
under `test/fake_agent` that `make installcheck` starts for the run.  Set
`DATALAKE_TEST_AGENT_ENDPOINT` to run the scenarios against a real agent
instead.  The cluster has to be started with
`datalake_fdw.meta_engine_for_testing = 'stub'`, because the DDL tests run
where there is no agent.

## Writing a storage backend

A backend is a shared library that answers one question: given a location and
its options, which `arrow::fs::FileSystem` reads and writes it.  Everything
else -- opening files, listing, error classification, memory accounting -- is
the extension's side of the boundary.

`make install` puts five headers under
`$(pg_config --includedir-server)/extension/datalake_fdw/`, and they are all a
backend includes:

```cpp
#include <arrow/filesystem/localfs.h>

#include "storage_backend.h"
#include "storage_backend_register.h"

extern "C" { PG_MODULE_MAGIC; void _PG_init(void); }

static arrow::Result<DatalakeMountedFs>
mount_mine(const DatalakeLocation *location, const DlKeyValue *kv, int nkv,
           const DatalakeStorageHost *host)
{
    DatalakeMountedFs mounted;

    mounted.fs = std::make_shared<arrow::fs::LocalFileSystem>(
        arrow::io::IOContext(dl_storage_host_pool(host)));
    mounted.root = location->path_prefix;
    return mounted;
}

static const DatalakeStorageBackend mine = {
    DL_STORAGE_ABI_VERSION, sizeof(DatalakeStorageBackend), "mine",
    ARROW_VERSION_STRING, DL_STORAGE_ABI_FINGERPRINT, mount_mine, NULL, NULL
};

void
_PG_init(void)
{
    DlErrCode rc = datalake_storage_register(&mine);

    if (rc != DL_OK)
        elog(ERROR, "could not register the \"mine\" storage backend");
}
```

Put the library in `shared_preload_libraries`.  The order does not matter:
registering pulls in `datalake_fdw` if it is not loaded yet.  Registration
only happens during preload, so that every backend process agrees on which
schemes exist.

`dltest/` in this directory is exactly that, built and installed as
`datalake_fdw_dltest`: a backend in a library of its own, compiled against the
installed headers and registering through `datalake_storage_register`.  The
regression suite preloads it, which is how the boundary described here is
tested rather than asserted.  It is not part of `datalake_fdw`, and a server
that does not name it has no `dltest` scheme.

What the extension calls on the filesystem it gets back, and nothing else:

* `GetFileInfo(path)` and `GetFileInfo(FileSelector)`
* `OpenInputFile`, then `GetSize`, `ReadAt` and `Read`
* `OpenOutputStream`, then `Write`, `Close` and `Abort`
* `DeleteFile`

Anything else may return `NotImplemented`.

The sketch above is the shape of a backend, not a correct one: Arrow's
`LocalFileSystem` truncates what it opens and its `Abort()` leaves the file
behind, so a backend built from it as written breaks the first two obligations
below.  `dltest/` is the worked example that does not.

Three obligations are worth stating, because a backend that gets them wrong
is wrong in ways tests elsewhere will not catch:

* **`Abort()` removes what this stream created, and only that.**  Nothing else
  deletes on a stream's behalf, because after a failed write the name may
  already belong to another writer.  If the stream never created anything --
  an upload that was never started -- abort does nothing.
* **Allocate through `host->pool`.**  Arrow's default pool is invisible to
  Cloudberry's memory accounting, and a query that allocates outside it is a
  query whose memory limit does not apply.
* **Classify failures.**  Return `arrow::Status::AlreadyExists` for a name in
  use, and for something missing an `IOError` whose text contains
  `does not exist` or `No such file or directory` -- those two phrases and
  nothing else, because the text also contains the caller's path and a status
  number or a service's error code matched inside it would turn an error
  *about* a path into an error about the path not existing.  Anything else is
  reported as an I/O error.

`abi_fingerprint` is checked at registration: the compiler's major version,
libstdc++'s dual-ABI setting and the Arrow version have to match the ones the
extension was built with, because `std::shared_ptr` and `arrow::Result` cross
the boundary by value.  Build a backend with the same toolchain and Arrow
package as the extension.

## Known limits

* The fingerprint catches the mismatches that occur in practice, not every
  possible one.  A backend built against a different C++ runtime can still
  register and then misbehave.
* Registering from inside a backend process instead of during preload affects
  only that process, and is not supported.
* Between checking that a name is free and creating it, another writer can
  take it.  Iceberg's file names are unique by construction, so this does not
  arise there.
* An upload abandoned by a crashed backend leaves its parts behind.  A bucket
  lifecycle rule that expires incomplete multipart uploads is the usual answer.
* Reading and writing through `s3://` costs a backend process about 15 MiB of
  resident memory that `gp_vmem_protect_limit` does not see: the SDK client,
  its connection and one part buffer are allocated by the SDK itself rather
  than through the tracked pool.  Measured against the same file written
  locally, that overhead stays flat as the object grows -- 7.9 MiB for a 2 MB
  file, 14.8 MiB for a 149 MB one -- so it is a per-process constant, not a
  cost per byte.
* A database that holds lake tables cannot serve as a template.  `CREATE
  DATABASE ... TEMPLATE` fails with the default strategy, because a lake
  table has no local files to copy.  With `STRATEGY file_copy` it succeeds,
  but the copy gets each Builtin table's pointer and not its files, which stay
  the database's that created the table: the copy refuses to use the table,
  and dropping it there removes the pointer and leaves the files alone.
* `DROP TABLE` of a table with `purge_on_drop` deletes the table's files once
  the drop has committed, and what is still to be deleted is kept only in the
  memory of the backend that ran it.  A backend that exits between the commit
  and the purge, or a storage error part-way through it (reported as a
  warning), leaves the files that were not deleted in the volume, and nothing
  records them to try again.  Nothing references them any more; removing them
  is the job of an orphan file cleanup that does not exist yet.
