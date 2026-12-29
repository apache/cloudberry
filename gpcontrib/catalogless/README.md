<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements.  See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Catalogless temporary results

Use `catalogless` to materialize intermediate query results in one
Cloudberry session. For example, an ETL job can split a large join into
several statements and read the output of one stage in the next.

Each stage writes its rows once, during `CREATE TABLE AS` (CTAS).
The extension stores rows sequentially in a single format. It buffers
file I/O and returns one row per executor call.

Each result keeps its metadata in memory and its rows in segment workfiles.
Creating and dropping a result adds no per-table rows to `pg_class`,
`pg_attribute`, `pg_type` or `pg_depend` on the coordinator or segments.
This avoids repeated catalog writes and the dead tuples that VACUUM would
need to clean up. Installing the extension creates the `catalogless`
schema and its functions once. Creating a result leaves `pg_temp`
uninitialized if the session has no ordinary temporary objects.

## Installation

Build the server and extension together on the coordinator and every
segment. The server must include the relation provider API in
`parser/parse_relation.h` and the MPP plan and workfile fixes.
The normal `gpcontrib` build includes the module. To build and install it
separately from a configured source tree, run
`make -C gpcontrib/catalogless install`.

Add `catalogless` to `shared_preload_libraries` on every instance, keeping
any existing entries. Restart the cluster and run the following command
in each database that will use the extension.

```sql
CREATE EXTENSION catalogless;
```

## Access and lifetime

An administrator must enable creation. The switch `catalogless.enable`
defaults to `off`. A superuser can set it in the current session or use
`ALTER DATABASE analytics SET catalogless.enable = on` for new sessions.
Turning it off leaves existing results accessible.

A role needs `USAGE` on the extension schema (granted to `PUBLIC` at
installation) and the privileges required by the source query. Creating a
result requires neither `TEMP` on the database nor `CREATE` on the schema.
The `TEMP` keyword specifies the session lifetime. Ordinary CTAS, including
`WITH (catalogless=false)`, keeps its normal privilege checks.

A catalogless table is a **read-only result**. Supply all its rows in
`CREATE TEMP TABLE catalogless.stage WITH (catalogless) AS SELECT ...`.
To process data in stages, create another result from the previous one.
You can also use a result as the source of an `INSERT` into an ordinary table.

You can create, read and drop results in a `READ ONLY` transaction.
The source query still obeys the transaction's read-only restrictions.
A result can occupy segment disk space across transactions. The normal
temporary file and workfile limits apply. The session can hold up to
1,024 results, with no separate byte limit for their combined size.

As with ordinary temporary tables, the default is **ON COMMIT PRESERVE ROWS**.
To limit the lifetime to one transaction, specify **ON COMMIT DROP**.
`ON COMMIT DELETE ROWS` is unsupported because a read-only result cannot
be filled again after its rows are removed.

```sql
SET catalogless.enable = on;

CREATE TEMP TABLE catalogless.stage WITH (catalogless) AS
SELECT i AS id FROM generate_series(1, 3) i DISTRIBUTED BY (id);

-- This works in autocommit. The CREATE has already committed.
SELECT count(*) FROM catalogless.stage;  -- 3

BEGIN;
CREATE TEMP TABLE catalogless.next_stage WITH (catalogless) AS
SELECT id + 3 AS id FROM catalogless.stage DISTRIBUTED BY (id);
SELECT * FROM catalogless.next_stage ORDER BY id;  -- 4, 5, 6
ROLLBACK;
SELECT count(*) FROM catalogless.stage;  -- 3

BEGIN;
CREATE TEMP TABLE catalogless.once_only WITH (catalogless) ON COMMIT DROP AS
SELECT * FROM catalogless.stage DISTRIBUTED BY (id);
COMMIT;

DROP TABLE catalogless.stage;
```

| Action | After a successful commit |
| --- | --- |
| Omitted or `ON COMMIT PRESERVE ROWS` | Keep the name, columns, distribution and rows in this session |
| `ON COMMIT DROP` | Release the entire result. With autocommit this happens when CREATE finishes |

A rollback removes new results and restores dropped names. Rolling back to
a savepoint restores the state at that savepoint. Dropping a previously
committed result retains its disk charges until the transaction commits
because rollback can restore it.

`DISCARD TEMP` clears the session's results and supports rollback. The
coordinator rejects it before dispatch if a cursor is still reading a
result. `DISCARD ALL` closes portals first. It sends a separate cleanup
command to the segment writers for catalogless results only. Cloudberry
keeps its usual notice and handling of ordinary temporary tables.

Disconnecting releases the files. If the writer gang is lost
and Cloudberry resets the distributed session, its temporary results are lost
as well. With connection pooling, use session affinity and clear temporary
objects before reusing a backend for another client.

## Name resolution and creation

**Always use the extension schema to read or drop a result.** Even with
`search_path = catalogless, public`, a bare `stage` cannot find a session
result. It follows the usual rules for CTEs and catalog tables.
`pg_temp.stage` refers only to an ordinary temporary table.

At creation, `CREATE TEMP TABLE stage WITH (catalogless) AS ...` is
shorthand for `CREATE TEMP TABLE catalogless.stage WITH (catalogless) AS ...`.
Other explicit schemas are rejected. The option is required in both forms.
An existing result or catalog relation in the extension schema causes
`42P07`. `IF NOT EXISTS` is unsupported (`0A000`), including under `EXPLAIN`.

Suppose `catalogless.stage` contains 7 and `public.stage` contains 99.
Each example starts with both present and the default search path.

| Statement | Effect |
| --- | --- |
| `SELECT id FROM catalogless.stage` | Reads 7 |
| `SELECT id FROM stage` | Reads 99 |
| `SELECT id FROM pg_temp.stage` | Fails unless an ordinary temporary table also exists |
| `INSERT INTO stage VALUES (2)` | Adds 2 to the permanent table |
| `INSERT INTO public.stage SELECT id FROM catalogless.stage` | Copies 7 into the permanent table |
| `DROP TABLE stage` | **Drops the permanent table** |
| `DROP TABLE catalogless.stage` | Removes only the session result |

If only the session result exists, `SELECT * FROM stage` fails with
`42P01`. Use a table alias for column references, for example
`SELECT s.id FROM catalogless.stage AS s`. Three-part column names
such as `catalogless.stage.id` are unsupported.

**A result has no relation OID.** `to_regclass('catalogless.stage')`
returns `NULL` for the result. The `regclass` cast, `pg_relation_size`,
`has_table_privilege` and `gp_dist_random` all require catalog relations.
If another session creates an actual relation in the extension schema,
catalog lookup takes precedence. Reserve the schema for the extension.

Only the coordinator resolves session results. It checks ownership
and dispatches a plan to read the files on the segments. SQL issued by
a function on a segment through SPI uses ordinary catalog lookup.
Pass the required values from the outer query to the function.

Modification targets use catalog lookup. `INSERT`, `UPDATE`, `DELETE`
and `MERGE` cannot write to a result. Row locks on results are rejected.
In a join, use `FOR UPDATE OF h` to lock only the ordinary table aliased
as `h`. The internal `catalogless_scan` function is reserved for the parser.

To export rows, use `COPY (SELECT * FROM catalogless.stage) TO STDOUT`.
Direct `COPY catalogless.stage`, indexes, statistics, `WITH NO DATA` and
`CREATE TABLE AS EXECUTE` are unsupported. Stored definitions such as views,
rules, policies and SQL-standard function bodies cannot reference a result.

## Storage and visibility

Each result records the subtransaction that created it and the one that
dropped it. Names are resolved by scanning the session registry and
skipping dropped results, so a replacement can use the same name.
Releasing a savepoint transfers both changes to its parent. Rollback
removes new results and clears the drop flags of older ones.

A writer on each participating segment owns one stream of inter-transaction
temporary files. Each physical component is at most 1 GiB. Writers register
all components in one workfile set. The file layer keeps the bytes charged
across commits until the files close. Inter-transaction files use the
database's default tablespace. The usual `temp_file_limit` and Cloudberry
workfile limits apply.

This requires `OpenTemporaryFile(true, ...)`. A `FileSet` would keep the
data on disk after `BufFileClose()`, but closing its file descriptors
releases both charges. Exporting a `BufFile` alone still leaves those
descriptors subject to transaction cleanup.

On each segment, the workfile set belongs to the command that created
the files. A failed CTAS releases its own files and leaves previously
committed results charged.

The extension reserves a shared path directory at startup on each instance,
sized for `gp_workfile_max_entries` components. Each key contains the session
ID, result ID and component number. Reader processes open the matching paths
read-only and close their own handles. Only the writer removes components.
The writer flushes the end marker before publishing the result. A cursor
pins that version of the table until it closes or materializes its rows.

### Row storage and memory

Each segment writer stores complete `MinimalTuple` records in sequence.
The first four bytes of each tuple hold its total length. A zero length
ends the stream, including an empty one.

The writer flattens external TOAST values and fills missing attributes
before storing a tuple. It flushes its `BLCKSZ`-byte I/O buffer when full
and once more at the end of the stream if any bytes remain. Several small
rows can share a single write. A large row can span buffers or even file
components.

The reader refills its own I/O buffer as needed. It reads the length,
assembles one tuple in a reusable aligned buffer and lends it to the
scan slot until the next clear. Consumers retaining a row must copy or
materialize it. Whole-row expressions such as `row_to_json(s)` use the
executor's composite Datum conversion in per-tuple memory.

### Transaction boundaries

During distributed two-phase commit, writers retain the files until the
prepared transaction's outcome is known. If the command finishing that
transaction fails, the writer checks the prepared transaction ID in the
commit log before applying or undoing its changes. Cloudberry rejects
user-issued `PREPARE TRANSACTION` on the coordinator before the extension
callback.

The session registry allows up to 1,024 identities including hidden entries
retained for rollback. Results have no relation OID or per-result catalog
dependencies. Use built-in non-composite columns, built-in collations and
built-in distribution operator classes. Use SELECT to read a result and
DROP TABLE to release it.

## Planner selection

Catalogless reads and CTAS use the PostgreSQL planner, even in a session
with `optimizer = on`. This applies to the whole statement, including
joins with ordinary tables. Other statements keep the session's optimizer
setting. Enable `optimizer_trace_fallback` to see an INFO message when
catalogless switches planners.

On a cluster built with ORCA, compare these two plans in the same session.

```sql
SET optimizer = on;
SET catalogless.enable = on;
CREATE TEMP TABLE catalogless.co_example WITH (catalogless) AS
SELECT i FROM generate_series(1, 120) i DISTRIBUTED BY (i);
EXPLAIN (COSTS OFF) SELECT count(*) FROM catalogless.co_example;
EXPLAIN (COSTS OFF) SELECT 1;
DROP TABLE catalogless.co_example;
```

The first plan shows `Optimizer: Postgres query optimizer` and
`Custom Scan (CataloglessRead)`. The second query can use GPORCA.

Catalogless disables direct dispatch during planning of reads and
writes so other hooks see all participating segments. For example, Anser
uses this set to count the producers of a runtime filter.

## How a query reaches the files

1. **Resolve the name.** At preload time the extension registers
   `resolve_from` as its parser callback through `ParseRelationHooks`.
   The parser tries visible CTEs and query-local ephemeral named
   relations, then looks up the name in the catalog. A catalog miss
   invokes providers in reverse registration order. A valid OID goes
   directly to the table open code. Errors opening that table or checking
   privileges never redirect a query to the session result. Only names
   explicitly qualified with `catalogless` enter the registry lookup.

2. **Describe the columns.** For a match, `resolveFrom` supplies a new
   `RangeFunction`. For example, the internal representation of
   `FROM catalogless.stage AS s` with one integer column resembles
   `FROM catalogless.catalogless_scan(42, 'stage') AS s(id integer)`.
   The virtual ID identifies the result even if the name is reused. The
   original SQL tree stays intact for reanalysis. The extension caches
   both successful and failed lookups of the marker function until the
   function or its schema changes.
3. **Choose the scan.** The marker declares `EXECUTE ON ANY`. The
   PostgreSQL planner invokes `CataloglessSetRelPathlist`, which checks the
   ID and tuple descriptor and replaces the function access path with a
   custom path carrying the stored distribution policy. The planner builds
   `CataloglessRead` from that path. The marker function never runs in
   this plan. The scan reads the local files directly.
   For a distributed input, filters that need parameters from the outer
   query run above the Motion.
4. **Execute the plan.** Before dispatch, the executor hook verifies the
   result ID and ownership. It pins the result for the lifetime of the
   query without changing the cached plan.
   For CTAS, the utility hook wraps the source plan in `CataloglessWrite`.
   Plain `EXPLAIN` shows the source plan without registering a target.
   `EXPLAIN ANALYZE` rejects a catalogless CTAS.

Modification targets and `gp_dist_random` bypass the provider. A CTE
can hide a source name but cannot hide a modification target.

The extension also rejects stored references to the marker. It checks views
during analysis and inspects `pg_depend` for rules, policies and functions
in the object access hook. A saved call could match another session's
result with the same virtual ID and name. The planner replaces the call
with a custom scan before the function body can check it.

A prepared statement may have resolved a name before a catalog table
existed. The coordinator records the `RELNAMENSP` hash of each referenced
name in the extension schema in a fixed-size bitmap. A matching
invalidation resets cached plans so the next execution resolves the name
again. A hash collision can cause an extra reset. Changes to the session
registry also reset cached plans.

## Regression tests

Run `make -C gpcontrib/catalogless installcheck` against a preloaded test
cluster with the matching server binaries on `PATH`. Install
`gp_debug_numsegments` for partial distribution tests and the
`gp_workfile_mgr` library for the accounting checks. The regression driver
creates the extension in the test database.

`catalogless_security` checks creation without `TEMP` or `CREATE`, revoked
schema access, column privileges, ownership and read-only transactions.
`catalogless_readonly` checks that direct, prepared and coordinator-side SPI
writes use catalog tables and leave session results intact. The session test covers
autocommit, prepared statements, savepoints, full rollback, commit actions,
held cursors across commit, DISCARD with a live reader and rejection
of user-issued PREPARE TRANSACTION. The workfile test checks retained byte
charges and cleanup after failed CTAS. The relation test exercises
CTE shadowing, qualified names, MERGE, prepared SELECT after recreation
and direct marker calls in stored definitions. `catalogless_orca` checks planner
fallback and the scan type for reads, joins and CTAS. It also checks that an
ordinary query can use GPORCA after a planning error.

Run `make -C src/test/modules/test_parse_relation_hooks install installcheck`
to test two relation providers on a development cluster without catalogless.
The module must be installed on all nodes. For the integration test, start a
cluster with catalogless preloaded and the extension installed. Run
`make -C gpcontrib/catalogless/test check-hooks` as a database superuser.
This loads the same read-only test provider after catalogless. To reverse
the order, preload `test_parse_relation_hooks` before `catalogless` on all
nodes and run `psql -X -v ON_ERROR_STOP=1 -f gpcontrib/catalogless/test/hooks.sql`.

To check interaction with Anser, use a three-segment cluster with
`anser.enable = on` and preload `anser` before `catalogless` on all nodes.
Run `psql -X -f gpcontrib/catalogless/test/anser.sql` in a database with
the extension installed. The test checks the plan and match counts for a
skewed join and CTAS. Repeat with the preload order reversed.

## Stream benchmark

On a disposable, preloaded cluster, use a database with the extension
installed and a role allowed to enable it. The script uses psycopg2 and
the usual libpq environment variables.

```sh
python3 gpcontrib/catalogless/test/stream.py --repeats 7 > samples.json
```

The script measures client wall time in milliseconds, including dispatch and
commit. It verifies results, discards one warmup, rotates the operation order
and prints medians to stderr. JSON contains the individual samples. It times
aggregates, CTAS from a heap, CTAS with a projection and a copy from another
catalogless result. Source setup and DROP are outside the measured interval.

Compare `count(*)` and `count(r.*)` on the same input to see the cost
of a query that requests a composite value. The timings cover the entire
statement, including any differences in plan shape.
