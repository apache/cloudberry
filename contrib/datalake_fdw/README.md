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

## Writing and reading lake tables

Tables of a Builtin catalog (`CREATE SERVER ... FOREIGN DATA WRAPPER
iceberg_catalog_fdw OPTIONS (type 'builtin')`) can be written with `INSERT`,
`UPDATE` and `DELETE`, and read with any query.

* **Writing.**  Each segment writes the rows it is given as Parquet files
  under `<base_path>/<schema>/<table>_<oid>/data/`, and starts a new file once
  one reaches `iceberg.target_file_size` (128 MB by default).  When the
  statement ends, the coordinator keeps the list of files for the
  transaction.
* **Changing rows.**  `UPDATE` and `DELETE` are merge-on-read: the segment
  a changed row is routed to records its position in its data file, and at
  the end of the statement writes the positions as an Iceberg position delete
  file; an `UPDATE` also writes the new row like an `INSERT`.  Every other
  Iceberg reader applies the deletes the same way.  A row a join matches
  twice is changed once, as in a heap table.
* **Transactions.**  Everything a transaction writes to a table is one
  Iceberg snapshot: when it commits, the coordinator has the agent stage all
  of its files on the table's current version, and moves the table's pointer
  to what was staged.  Until then, a statement that reads a table the
  transaction wrote reads a version staged the same way and kept to the
  transaction, so every statement reads what the ones before it wrote.  A
  transaction or savepoint that rolls back takes its files with it.
  `PREPARE TRANSACTION` of a transaction that wrote a lake table is refused.
* **Concurrent writers.**  An `UPDATE` or `DELETE` locks the table's pointer
  before it reads the table, until its transaction ends, so the rows it
  changes are the current ones and another writer waits for it rather than
  commit in between.  Under `READ COMMITTED` it waits out a writer that holds
  the lock and changes what that writer committed.  Under `REPEATABLE READ`
  and `SERIALIZABLE` the current version has to be the one the transaction's
  snapshot sees: if another transaction committed one since, the statement
  fails with a serialization error, as an `UPDATE` of a heap row changed since
  the snapshot does.  An `INSERT` takes the lock when it commits, and its
  files go on whatever version is current then, at any isolation level, so
  concurrent `INSERT`s, which read nothing they could conflict with, queue
  rather than fail.  The deletes are checked against whatever was committed
  since the snapshot they were made against; should a writer the lock does
  not reach have committed something they might have had to see, the commit
  fails with a serialization error rather than apply them to rows that writer
  changed.
* **Reading.**  At each execution the coordinator asks the agent for the
  files of the table's current version and puts the list in the plan; the
  segments running the scan divide it between them.  A plan that is kept
  reads the version current when it runs.  Only the columns a query uses are
  read, matched to the files' columns by Iceberg field id.
* **Whose credentials.**  A lake table's files are read and written with its
  owner's user mapping for the volume, not the querying user's: whoever is
  granted the table can use it without being given the volume, and the
  volume's keys are never lent to anyone else.
* **Partitioning.**  `WITH (partition_by = '...')` partitions a table the
  way Iceberg does, hidden behind the columns: a list of columns and
  transforms of columns, `region, day(ts), bucket(16, id), truncate(4, name)`,
  with `year`, `month`, `day` and `hour` of dates and timestamps,
  `bucket(N, col)` and `truncate(N, col)`.  The table stays one table; each
  row's partition picks the data file it goes in, under a directory of the
  partition's own, and any Iceberg reader can prune by it.  The spec is
  checked against the columns when the table is created and cannot be changed
  afterwards.  The transforms are Iceberg's to the bit -- a bucket is the
  spec's Murmur3 of the value, a day is a day in UTC.
* **Numbers.**  `numeric(p,s)` is stored as an Iceberg `decimal(p,s)`, so it
  needs a declared precision of at most 38 and a scale from 0 to the
  precision; a `numeric` without one is refused when the table is created --
  declare the precision, or use `float8`.  `NaN` has no decimal and is refused
  when written.  A file whose decimal is wider than the column is read value
  by value, and a value that does not fit the column is an error.
* **Strings.**  A lake table stores strings and column names as UTF-8, so it
  can only be created in a UTF-8 database.

| Setting | |
|---|---|
| `iceberg.target_file_size` | The size at which a segment starts a new data file, 128 MB by default.  A file closes at a row group boundary, so it may run over by up to one row group. |
| `iceberg.batch_rows` | Rows per batch between the executor and a data file, 16384 by default. |
| `iceberg.max_open_files` | The most data files a segment keeps open while writing one partitioned table, 16 by default.  Rows gather by partition and a full batch is written at a time, so rows arriving in any order still reach few files per partition; past the limit, the file written to least recently is finished.  The memory one file may hold is divided among the open ones. |

Not done yet, and refused before anything is written: `MERGE`,
`DELETE ... RETURNING`, `SELECT ... FOR UPDATE` or `FOR SHARE`, `UPDATE` or
`DELETE` of a table with row triggers, `COPY` in either direction
(`COPY (SELECT ...) TO` works), reading a table with equality delete files
(which other engines may write), and reading or writing a table of any other
catalog type.

## Backing up lake tables

`pg_dump` dumps a table's rows with `COPY ... TO`, which a lake table
refuses, so a `pg_dump` that takes in a lake table holding rows fails.  Dump
with `--inserts` or `--column-inserts` instead: the rows are written as
`INSERT` statements, and restoring the dump -- with `psql`, or `pg_restore`
for an archive format -- writes them through the lake table's own `INSERT`.
The restored table is a new Iceberg table in its volume, with files of its
own.

Each `INSERT` of the dump is a transaction of its own, which makes a version
of the table and data files of its own: 300 rows dumped with `--inserts`
alone restore as 300 versions and 300 files.  `--rows-per-insert` (1000,
say) restores them in a few statements instead.  A restore in one
transaction (`psql --single-transaction`) fails: a segment that joins it
part way refuses the table access method the dump sets, which the dump's
`CREATE EXTENSION` made in the same transaction, not yet committed.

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
* The files of an `INSERT` that fails, or of a transaction that rolls back,
  stay in the volume, as do the metadata files of versions that never became
  current -- among them the versions a transaction staged to read its own
  writes.  Nothing references them; removing them is the job of an orphan
  file cleanup that does not exist yet.
* The deletes of an `UPDATE` or `DELETE` conflict with any rows committed
  since the snapshot they were made against, wherever those rows are: the
  check is not narrowed to the partitions or the rows the statement read.
  Behind the pointer's lock nothing is committed in between, so this matters
  only for a writer the lock does not reach.
* A scan reads every file of the version: neither the files' statistics nor
  their partitions are used to skip any yet, and every row is checked against
  the query's conditions.
* A partition spec cannot be changed once the table is created (no partition
  evolution).  Writing a table with many more partitions than
  `iceberg.max_open_files`, from rows in no particular order, ends files early
  to stay within memory, so it leaves more, smaller files; inserting the rows
  ordered by partition avoids that.
* A `truncate` of an integer column takes a width of at most 2^30
  (1073741824), and a value whose truncation would be less than the least
  `int` or `bigint` is refused when it is written.  Past either, Java's
  Iceberg computes the partition with an integer that wraps around and an
  engine that does not would find the row in another partition.
* Each partition a statement writes keeps a batch of its own until the
  statement ends.  A partition key that is nearly unique per row -- an
  identity partition on an id, say -- keeps one for nearly every row, and
  once the rows gathered reach `iceberg.batch_rows` times
  `iceberg.max_open_files`, each new row looks through every partition seen
  so far and ends a file of a row or two, so such a write slows down as it
  goes and leaves about a file per row.
* A position delete file records no range of the data files it names, so a
  reader applies each one to every data file older than it, and a segment
  reads each one that applies to its files.  The rows skipped are right
  either way; only the reading costs more as deletes accumulate, until a
  compaction that does not exist yet rewrites them away.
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
* Everything a transaction wrote to one table goes to the agent in one
  request, when the transaction commits or when one of its statements reads
  the table back, and the client sends at most 64 MiB in a request.  A file
  takes its path and about 20 bytes more, so with paths of about 100
  characters that is some 550,000 files to one table in one transaction,
  fewer with longer paths or partition values.  Past it the request fails,
  and with it the transaction.
* Before a scan starts, the coordinator reads the whole list of the
  version's files from the agent and puts it in the plan, which goes to the
  segments: a version of very many files costs coordinator memory and plan
  size in proportion, some hundreds of bytes a file.
* A `DROP TABLE` with `purge_on_drop` removes what the table's current
  version reaches and the files the dropping transaction wrote, but not the
  manifests of a version that transaction staged only to read its own
  writes: an `INSERT`, a `SELECT` of the same table and the `DROP` in one
  transaction leave that version's manifest list and manifest in the
  table's `metadata/` directory.
