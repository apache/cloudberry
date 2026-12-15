/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.cloudberry.dlagent.iceberg;

import org.apache.cloudberry.dlagent.error.AgentException;
import org.apache.cloudberry.dlagent.proto.AuditContext;
import org.apache.cloudberry.dlagent.proto.BusinessErrorCode;
import org.apache.cloudberry.dlagent.proto.FileMeta;
import org.apache.cloudberry.dlagent.proto.FilterExpr;
import org.apache.cloudberry.dlagent.proto.Fragment;
import org.apache.cloudberry.dlagent.proto.FragmentBatch;
import org.apache.cloudberry.dlagent.proto.TypedValue;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The metadata-location kernel against the local file system. */
class IcebergTablesTest {
    static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));

    @TempDir
    Path dir;

    private FileIOCache ios;
    private IcebergTables tables;
    private String tableLocation;

    @BeforeEach
    void setUp() {
        ios = new FileIOCache();
        tables = new IcebergTables(ios, new OperationClaims());
        tableLocation = dir.toUri().toString() + "t1";
    }

    @AfterEach
    void tearDown() {
        ios.close();
    }

    private TableAccess create() {
        IcebergTables.Created created = tables.create(new TableAccess("db.ns.t1", "", tableLocation, Map.of()),
                SCHEMA, PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of(), "create-1",
                AuditContext.newBuilder().setUserId("alice").build());
        return at(created.metadataLocation());
    }

    private static TableAccess at(String metadataLocation) {
        return new TableAccess("db.ns.t1", metadataLocation, "", Map.of());
    }

    static FileMeta data(String path, long size, long rows) {
        return FileMeta.newBuilder().setPath(path).setFormat(org.apache.cloudberry.dlagent.proto.FileFormat.FILE_FORMAT_PARQUET)
                .setFileSize(size).setRecordCount(rows).setContent(org.apache.cloudberry.dlagent.proto.FileContent.FILE_CONTENT_DATA).build();
    }

    static FileMeta positionDeletes(String path) {
        return FileMeta.newBuilder().setPath(path).setFormat(org.apache.cloudberry.dlagent.proto.FileFormat.FILE_FORMAT_PARQUET)
                .setFileSize(10).setRecordCount(1)
                .setContent(org.apache.cloudberry.dlagent.proto.FileContent.FILE_CONTENT_POSITION_DELETES).build();
    }

    private static IcebergTables.WriteChange write(TableMetadata base, String operationId, Long starting,
                                                   FileMeta... files) {
        return new IcebergTables.WriteChange(List.of(files), starting, base.uuid(), operationId,
                AuditContext.newBuilder().setQueryId("q1").build(), Map.of());
    }

    private TableMetadata read(String location) {
        try (FileIOCache.Lease lease = ios.acquire(Map.of())) {
            return TableMetadataParser.read(lease.io(), location);
        }
    }

    private int metadataFiles() {
        File[] files = new File(dir.toFile(), "t1/metadata").listFiles(
                (d, name) -> name.endsWith(".metadata.json"));
        return files == null ? 0 : files.length;
    }

    @Test
    void createWritesTheFirstVersionAtTheLocation() {
        TableAccess table = create();
        assertTrue(table.metadataLocation().startsWith(tableLocation + "/metadata/00000-"),
                table.metadataLocation());
        TableMetadata metadata = read(table.metadataLocation());
        assertEquals(2, metadata.formatVersion());
        assertTrue(metadata.schema().sameSchema(SCHEMA));
        assertEquals(tableLocation, metadata.location());
        assertEquals("alice", metadata.property(IcebergTables.USER, ""));
        assertNull(metadata.currentSnapshot());
        assertTrue(tables.exists(table));
    }

    /* The first file follows write.metadata.compression-codec, as every later one does. */
    @Test
    void createNamesTheFirstFileForTheCompressionCodec() {
        IcebergTables.Created created = tables.create(new TableAccess("db.ns.t1", "", tableLocation, Map.of()),
                SCHEMA, PartitionSpec.unpartitioned(), SortOrder.unsorted(),
                Map.of(TableProperties.METADATA_COMPRESSION, "gzip"), "create-gz", null);
        assertTrue(created.metadataLocation().startsWith(tableLocation + "/metadata/00000-"),
                created.metadataLocation());
        assertTrue(created.metadataLocation().endsWith(".gz.metadata.json"), created.metadataLocation());
        assertTrue(read(created.metadataLocation()).schema().sameSchema(SCHEMA));

        AgentException unknown = assertThrows(AgentException.class, () -> tables.create(
                new TableAccess("t", "", tableLocation + "_x", Map.of()), SCHEMA, PartitionSpec.unpartitioned(),
                SortOrder.unsorted(), Map.of(TableProperties.METADATA_COMPRESSION, "no-such-codec"), "", null));
        assertEquals(AgentException.Code.INVALID_ARGUMENT, unknown.code());
    }

    @Test
    void createRetriedWithTheSameOperationIdIsTheFirstCreate() {
        TableAccess first = create();
        TableAccess second = create();
        assertEquals(first.metadataLocation(), second.metadataLocation());
        assertEquals(1, metadataFiles());
    }

    @Test
    void createOverAnotherTableIsAlreadyExists() {
        create();
        AgentException e = assertThrows(AgentException.class, () -> tables.create(
                new TableAccess("t", "", tableLocation, Map.of()), SCHEMA, PartitionSpec.unpartitioned(),
                SortOrder.unsorted(), Map.of(), "create-2", null));
        assertEquals(AgentException.Code.ALREADY_EXISTS, e.code());
        String explicit = tableLocation + "/metadata/00000-explicit.metadata.json";
        tables.create(new TableAccess("t", explicit, "", Map.of()), SCHEMA, PartitionSpec.unpartitioned(),
                SortOrder.unsorted(), Map.of(), "", null);
        AgentException again = assertThrows(AgentException.class, () -> tables.create(
                new TableAccess("t", explicit, "", Map.of()), SCHEMA, PartitionSpec.unpartitioned(),
                SortOrder.unsorted(), Map.of(), "", null));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_ALREADY_EXISTS, again.businessCode());
    }

    private Callable<String> createAt(String location, String operationId, CyclicBarrier start) {
        return () -> {
            start.await();
            return tables.create(new TableAccess("t", "", location, Map.of()), SCHEMA,
                    PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of(), operationId, null)
                    .metadataLocation();
        };
    }

    private int metadataFilesAt(String table) {
        File[] files = new File(dir.toFile(), table + "/metadata").listFiles(
                (d, name) -> name.endsWith(".metadata.json"));
        return files == null ? 0 : files.length;
    }

    /*
     * Creates at one location that are not copies of one request -- each
     * with its own operation_id, or none -- make one table between them: the
     * others are told it exists.
     */
    @Test
    void concurrentCreatesAtOneLocationMakeOneTable() throws Exception {
        int callers = 8;
        int rounds = 10;
        List<String> outcomes = new ArrayList<>();
        ExecutorService pool = Executors.newFixedThreadPool(callers);
        try {
            for (int round = 0; round < rounds; round++) {
                String table = "race" + round;
                CyclicBarrier start = new CyclicBarrier(callers);
                List<Future<String>> results = new ArrayList<>();
                for (int i = 0; i < callers; i++) {
                    String operationId = i == 0 ? "" : "create-" + i;
                    results.add(pool.submit(createAt(dir.toUri() + table, operationId, start)));
                }
                int created = 0;
                List<String> unexpected = new ArrayList<>();
                for (Future<String> result : results) {
                    try {
                        result.get();
                        created++;
                    } catch (ExecutionException failed) {
                        Throwable error = failed.getCause();
                        if (!(error instanceof AgentException refused
                                && refused.code() == AgentException.Code.ALREADY_EXISTS)) {
                            unexpected.add(error + " caused by " + error.getCause());
                        }
                    }
                }
                outcomes.add(created + " created, " + metadataFilesAt(table) + " written"
                        + (unexpected.isEmpty() ? "" : ", " + unexpected));
            }
        } finally {
            pool.shutdownNow();
        }
        assertEquals(Collections.nCopies(rounds, "1 created, 1 written"), outcomes,
                "every other create is refused with ALREADY_EXISTS");
    }

    /* Copies of one create, sent at once, are still one create. */
    @Test
    void concurrentCopiesOfOneCreateGetOneAnswer() throws Exception {
        int callers = 8;
        ExecutorService pool = Executors.newFixedThreadPool(callers);
        try {
            CyclicBarrier start = new CyclicBarrier(callers);
            List<Future<String>> results = new ArrayList<>();
            for (int i = 0; i < callers; i++) {
                results.add(pool.submit(createAt(dir.toUri() + "copies", "create-1", start)));
            }
            String first = results.get(0).get();
            for (Future<String> result : results) {
                assertEquals(first, result.get());
            }
        } finally {
            pool.shutdownNow();
        }
        assertEquals(1, metadataFilesAt("copies"));
    }

    @Test
    void missingVersionIsNotFoundAndAbsent() {
        TableAccess missing = at(tableLocation + "/metadata/00000-none.metadata.json");
        assertFalse(tables.exists(missing));
        AgentException e = assertThrows(AgentException.class, () -> tables.read(missing, t -> t));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_NOT_FOUND, e.businessCode());
    }

    @Test
    void dropChecksTheUuidAndPurgeRemovesWhatTheVersionReaches() {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        AgentException wrong = assertThrows(AgentException.class,
                () -> tables.drop(table, true, "00000000-0000-0000-0000-000000000000"));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_CONFLICT, wrong.businessCode());
        assertThrows(AgentException.class, () -> tables.drop(table, true, ""));

        IcebergTables.Staged staged = tables.stageAppend(table,
                write(base, "op-1", null, data(tableLocation + "/data/a.parquet", 100, 10)));
        TableAccess head = at(staged.metadataLocation());
        tables.drop(head, false, base.uuid());
        assertTrue(tables.exists(head), "a drop without purge leaves the files to the caller");
        tables.drop(head, true, base.uuid());
        assertFalse(tables.exists(head));
        assertFalse(tables.exists(table), "the purge removes the versions in the log too");
    }

    @Test
    void stagedAppendLeavesTheBaseAndIsAppliedOnce() {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        IcebergTables.WriteChange change = write(base, "op-1", null,
                data(tableLocation + "/data/a.parquet", 100, 10));
        IcebergTables.Staged staged = tables.stageAppend(table, change);
        assertNotEquals(table.metadataLocation(), staged.metadataLocation());
        assertTrue(staged.metadataLocation().contains("/metadata/00001-"), staged.metadataLocation());
        assertFalse(staged.alreadyApplied());
        assertNull(read(table.metadataLocation()).currentSnapshot(), "the base is untouched");

        Snapshot snapshot = read(staged.metadataLocation()).currentSnapshot();
        assertEquals("op-1", snapshot.summary().get(IcebergTables.OPERATION_ID));
        assertEquals("q1", snapshot.summary().get(IcebergTables.QUERY_ID));
        assertEquals("10", snapshot.summary().get("total-records"));
        assertEquals(table.metadataLocation(),
                read(staged.metadataLocation()).previousFiles().get(0).file());

        // A retry in a new process: no in-memory claim, the same file.
        IcebergTables fresh = new IcebergTables(ios, new OperationClaims());
        assertEquals(staged.metadataLocation(), fresh.stageAppend(table, change).metadataLocation());
        assertEquals(staged.metadataLocation(), tables.stageAppend(table, change).metadataLocation());
        assertEquals(2, metadataFiles(), "one created, one staged, however many retries");

        AgentException reused = assertThrows(AgentException.class, () -> fresh.stageAppend(table,
                write(base, "op-1", null, data(tableLocation + "/data/b.parquet", 100, 10))));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_INVALID_ARGUMENT, reused.businessCode());

        // Once committed, asking again against the new head stages nothing.
        IcebergTables.Staged again = tables.stageAppend(at(staged.metadataLocation()), change);
        assertTrue(again.alreadyApplied());
        assertEquals(staged.metadataLocation(), again.metadataLocation());
        assertEquals(2, metadataFiles());
    }

    @Test
    void concurrentRetriesWriteOneFile() throws Exception {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        IcebergTables.WriteChange change = write(base, "op-c", null,
                data(tableLocation + "/data/a.parquet", 100, 10));
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            List<Future<String>> results = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                // Half share this process's claims, half behave like other processes.
                IcebergTables caller = i % 2 == 0 ? tables : new IcebergTables(ios, new OperationClaims());
                Callable<String> call = () -> caller.stageAppend(table, change).metadataLocation();
                results.add(pool.submit(call));
            }
            String first = results.get(0).get();
            for (Future<String> r : results) {
                assertEquals(first, r.get());
            }
        } finally {
            pool.shutdownNow();
        }
        assertEquals(2, metadataFiles());
    }

    @Test
    void stagedAppendChecksUuidAndOperationId() {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        AgentException noId = assertThrows(AgentException.class, () -> tables.stageAppend(table,
                write(base, "", null, data(tableLocation + "/data/a.parquet", 1, 1))));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_INVALID_ARGUMENT, noId.businessCode());
        AgentException wrongTable = assertThrows(AgentException.class, () -> tables.stageAppend(table,
                new IcebergTables.WriteChange(List.of(), null, "someone-else", "op", null, Map.of())));
        assertEquals(AgentException.Code.FAILED_PRECONDITION, wrongTable.code());
        AgentException deletes = assertThrows(AgentException.class, () -> tables.stageAppend(table,
                write(base, "op", null, positionDeletes(tableLocation + "/data/d.parquet"))));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_INVALID_ARGUMENT, deletes.businessCode());
    }

    @Test
    void stagedUpdateConflictsWithAConcurrentDelete() {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        String a = tableLocation + "/data/a.parquet";
        IcebergTables.Staged s1 = tables.stageAppend(table, write(base, "insert", null, data(a, 100, 10)));
        TableMetadata v1 = s1.metadata();
        long planned = v1.currentSnapshot().snapshotId();

        // An update whose deletes touch a: it stages on v1.
        IcebergTables.Staged update = tables.stageUpdate(at(s1.metadataLocation()), write(v1, "update-1",
                planned, positionDeletes(tableLocation + "/data/d1.parquet"),
                data(tableLocation + "/data/b.parquet", 50, 5)));
        Snapshot delta = update.metadata().currentSnapshot();
        assertEquals("overwrite", delta.operation());

        // Another statement, planned at the same snapshot, arrives after the
        // first committed: its base is the first's staged file.
        AgentException conflict = assertThrows(AgentException.class, () -> tables.stageUpdate(
                at(update.metadataLocation()), write(update.metadata(), "update-2", planned,
                        positionDeletes(tableLocation + "/data/d2.parquet"))));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_CONFLICT, conflict.businessCode());
        assertEquals(AgentException.Code.ABORTED, conflict.code());

        // Leaving the baseline out says the statement read no snapshot: every
        // commit the base has is checked, so a table with data conflicts.
        AgentException noBaseline = assertThrows(AgentException.class, () -> tables.stageUpdate(
                at(s1.metadataLocation()), write(v1, "update-3", null,
                        positionDeletes(tableLocation + "/data/d3.parquet"))));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_CONFLICT, noBaseline.businessCode());
    }

    /*
     * A transaction's change is staged again on whatever is current when it
     * commits.  Whatever was committed since the snapshot it read is checked,
     * kind by kind; what did not touch it lets the change through.
     */
    @Test
    void stagedUpdateIsCheckedAgainstEachKindOfConcurrentCommit() {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        String a = tableLocation + "/data/a.parquet";
        IcebergTables.Staged v1 = tables.stageAppend(table, write(base, "insert", null, data(a, 100, 10)));
        long planned = v1.metadata().currentSnapshot().snapshotId();

        // Nothing committed since: staged on the version read, it goes through.
        IcebergTables.Staged alone = tables.stageUpdate(at(v1.metadataLocation()), write(base, "alone",
                planned, positionDeletes(tableLocation + "/data/d0.parquet")));
        assertEquals("delete", alone.metadata().currentSnapshot().operation());

        // Rows added since: the deletes might have had to see them.
        IcebergTables.Staged appended = tables.stageAppend(at(v1.metadataLocation()),
                write(base, "insert-2", null, data(tableLocation + "/data/b.parquet", 100, 10)));
        AgentException added = assertThrows(AgentException.class, () -> tables.stageUpdate(
                at(appended.metadataLocation()), write(base, "after-append", planned,
                        positionDeletes(tableLocation + "/data/d1.parquet"))));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_CONFLICT, added.businessCode());

        // A file read was removed since: the positions named in it are gone.
        IcebergTables.Staged truncated = tables.stageTruncate(at(v1.metadataLocation()), base.uuid(),
                "truncate", null);
        AgentException removed = assertThrows(AgentException.class, () -> tables.stageUpdate(
                at(truncated.metadataLocation()), write(base, "after-truncate", planned,
                        positionDeletes(tableLocation + "/data/d2.parquet"))));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_CONFLICT, removed.businessCode());
    }

    /*
     * A transaction that inserted into a table with no rows and then deleted
     * some of them read a version with no snapshot.  Staged on that version,
     * it goes through; staged on one where someone else added rows since, it
     * conflicts, as its deletes might have had to see them.
     */
    @Test
    void stagedUpdateOfAVersionWithNoSnapshot() {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        String own = tableLocation + "/data/own.parquet";

        IcebergTables.Staged staged = tables.stageUpdate(table, write(base, "own",
                null, data(own, 100, 10),
                positionDeletes(tableLocation + "/data/d.parquet")));
        Snapshot snapshot = staged.metadata().currentSnapshot();
        assertEquals("1", snapshot.summary().get("added-data-files"));
        assertEquals("1", snapshot.summary().get("added-delete-files"));

        IcebergTables.Staged other = tables.stageAppend(table,
                write(base, "other", null, data(tableLocation + "/data/other.parquet", 100, 10)));
        AgentException conflict = assertThrows(AgentException.class, () -> tables.stageUpdate(
                at(other.metadataLocation()), write(base, "own-2", null,
                        data(own, 100, 10), positionDeletes(tableLocation + "/data/d.parquet"))));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_CONFLICT, conflict.businessCode());
    }

    @Test
    void truncateAndSchemaChangesStage() {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        IcebergTables.Staged s1 = tables.stageAppend(table,
                write(base, "insert", null, data(tableLocation + "/data/a.parquet", 100, 10)));

        IcebergTables.Staged truncated = tables.stageTruncate(at(s1.metadataLocation()), base.uuid(),
                "truncate-1", null);
        assertEquals("0", truncated.metadata().currentSnapshot().summary().get("total-data-files"));

        IcebergTables.Staged altered = tables.stageSchemaChange(at(truncated.metadataLocation()), base.uuid(),
                truncated.metadata().currentSchemaId(), List.of(
                        new IcebergTables.SchemaChange.AddColumn("score", Types.DoubleType.get(), null),
                        new IcebergTables.SchemaChange.RenameColumn("name", "label"),
                        new IcebergTables.SchemaChange.DropColumn("id")),
                "alter-1");
        Schema schema = altered.metadata().schema();
        assertEquals(List.of("label", "score"), schema.columns().stream().map(Types.NestedField::name).toList());
        assertEquals(2, schema.findField("label").fieldId(), "a rename keeps the field id");

        IcebergTables.Staged retried = new IcebergTables(ios, new OperationClaims()).stageSchemaChange(
                at(truncated.metadataLocation()), base.uuid(), truncated.metadata().currentSchemaId(),
                List.of(new IcebergTables.SchemaChange.AddColumn("score", Types.DoubleType.get(), null),
                        new IcebergTables.SchemaChange.RenameColumn("name", "label"),
                        new IcebergTables.SchemaChange.DropColumn("id")), "alter-1");
        assertEquals(altered.metadataLocation(), retried.metadataLocation());

        AgentException stale = assertThrows(AgentException.class, () -> tables.stageSchemaChange(
                at(altered.metadataLocation()), base.uuid(), truncated.metadata().currentSchemaId(),
                List.of(new IcebergTables.SchemaChange.DropColumn("label")), "alter-2"));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_CONFLICT, stale.businessCode());
        AgentException invalid = assertThrows(AgentException.class, () -> tables.stageSchemaChange(
                at(altered.metadataLocation()), base.uuid(), -1,
                List.of(new IcebergTables.SchemaChange.DropColumn("nope")), "alter-3"));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_INVALID_ARGUMENT, invalid.businessCode());
    }

    @Test
    void planningStreamsSplitsWithTheirDeletesAndResiduals() {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        IcebergTables.Staged s1 = tables.stageAppend(table, write(base, "insert", null,
                data(tableLocation + "/data/a.parquet", 300, 30),
                data(tableLocation + "/data/b.parquet", 100, 10)));
        long planned = s1.metadata().currentSnapshot().snapshotId();
        IcebergTables.Staged s2 = tables.stageUpdate(at(s1.metadataLocation()), write(s1.metadata(), "delete",
                planned, positionDeletes(tableLocation + "/data/d.parquet")));

        List<Fragment> fragments = new ArrayList<>();
        int batches = 0;
        try (FragmentPlan plan = tables.planFragments(at(s2.metadataLocation()), null, 100, 2)) {
            while (plan.hasNext()) {
                FragmentBatch batch = plan.next();
                batches++;
                assertEquals(FragmentPlan.CONTRACT_VERSION, batch.getContractVersion());
                assertTrue(batch.getFragmentsCount() <= 2);
                assertEquals(1, batch.getDeletePoolCount(), "each delete file once per batch");
                for (Fragment f : batch.getFragmentsList()) {
                    assertEquals(List.of(0), f.getDeleteIndexesList());
                    assertFalse(f.hasAssignedSegment(), "the dispatcher assigns segments, not planning");
                    assertTrue(f.hasSplitLength());
                    assertEquals(org.apache.cloudberry.dlagent.proto.FileFormat.FILE_FORMAT_PARQUET, f.getFormat());
                    assertFalse(f.hasResidual());
                }
                fragments.addAll(batch.getFragmentsList());
            }
        }
        assertEquals(4, fragments.size(), "a: three splits of 100, b: one");
        assertEquals(2, batches);
        long aBytes = fragments.stream().filter(f -> f.getDataFilePath().endsWith("a.parquet"))
                .mapToLong(Fragment::getSplitLength).sum();
        assertEquals(300, aBytes);

        FilterExpr idIsSeven = FilterExpr.newBuilder().setOp(FilterExpr.Op.EQ).setFieldId(1)
                .addLiterals(TypedValue.newBuilder().setI64(7)).build();
        try (FragmentPlan plan = tables.planFragments(at(s2.metadataLocation()), idIsSeven, 1000, 100)) {
            FragmentBatch batch = plan.next();
            assertEquals(2, batch.getFragmentsCount());
            assertEquals(FilterExpr.Op.EQ, batch.getFragments(0).getResidual().getOp());
            assertFalse(plan.hasNext());
        }
        FilterExpr badField = idIsSeven.toBuilder().setFieldId(99).build();
        AgentException e = assertThrows(AgentException.class,
                () -> tables.planFragments(at(s2.metadataLocation()), badField, 1000, 100));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_INVALID_ARGUMENT, e.businessCode());
    }

    @Test
    void fileGroupsPackSmallFiles() {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        List<FileMeta> files = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            files.add(data(tableLocation + "/data/f" + i + ".parquet", 400, 1));
        }
        IcebergTables.Staged s1 = tables.stageAppend(table, new IcebergTables.WriteChange(files, null,
                base.uuid(), "insert", null, Map.of()));
        List<FileGroups.Group> groups = tables.planFileGroups(at(s1.metadataLocation()), null, 1000, 2);
        assertEquals(List.of(2, 2), groups.stream().map(g -> g.dataFiles().size()).toList(),
                "two pairs fit 1000 bytes; the fifth file alone is under the minimum");
        assertEquals(groups.get(0).groupId(),
                tables.planFileGroups(at(s1.metadataLocation()), null, 1000, 2).get(0).groupId());
    }

    @Test
    void unknownSchemesAreRefused() {
        AgentException e = assertThrows(AgentException.class,
                () -> tables.exists(at("hdfs://nn/t/metadata/00000-x.metadata.json")));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_INVALID_ARGUMENT, e.businessCode());
    }

    @Test
    void localFileIoHandlesCaseSpacesAndPrefixBoundaries() throws Exception {
        java.nio.file.Path withSpace = dir.resolve("my dir").resolve("sub");
        java.nio.file.Files.createDirectories(withSpace);
        LocalFileIO local = new LocalFileIO();
        String spaced = "FILE://" + withSpace.toAbsolutePath() + "/a.txt";
        try (var out = local.newOutputFile(spaced).create()) {
            out.write("one".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        }
        assertTrue(local.newInputFile(spaced).exists());
        assertThrows(org.apache.iceberg.exceptions.AlreadyExistsException.class,
                () -> local.newOutputFile(spaced).create());

        assertThrows(AgentException.class, () -> LocalFileIO.file("file:relative/x.json"));
        assertThrows(AgentException.class, () -> LocalFileIO.file("file://somehost/tmp/x.json"));

        java.nio.file.Path metaOld = dir.resolve("prefix_test").resolve("metadata_old");
        java.nio.file.Files.createDirectories(metaOld);
        java.nio.file.Files.writeString(metaOld.resolve("00000-old.metadata.json"), "{}");
        List<String> listed = new ArrayList<>();
        local.listPrefix(dir.resolve("prefix_test").resolve("metadata") + "/")
                .forEach(fi -> listed.add(fi.location()));
        assertTrue(listed.isEmpty(), "metadata/ must not match metadata_old/: " + listed);
    }

    @Test
    void operationClaimsNeverEvictsInFlightClaim() throws Exception {
        OperationClaims claims = new OperationClaims(1, java.time.Duration.ofHours(1),
                java.time.Clock.systemUTC());
        java.util.concurrent.CountDownLatch started = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.atomic.AtomicInteger runs = new java.util.concurrent.atomic.AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<String> first = pool.submit(() -> claims.run("t", "op", "f", "base", () -> {
                runs.incrementAndGet();
                started.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return "first";
            }));
            started.await();
            // Two unrelated completed ops force size-based eviction while "op" is still in flight.
            claims.run("t", "other-1", "g1", "base", () -> "other-1");
            claims.run("t", "other-2", "g2", "base", () -> "other-2");
            Future<String> replay = pool.submit(() -> claims.run("t", "op", "f", "base", () -> {
                runs.incrementAndGet();
                return "duplicate";
            }));
            Thread.sleep(50);
            release.countDown();
            assertEquals("first", first.get());
            assertEquals("first", replay.get());
            assertEquals(1, runs.get());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void s3Http400RequestTimeoutStaysRetryableUnavailable() {
        software.amazon.awssdk.services.s3.model.S3Exception timeout =
                (software.amazon.awssdk.services.s3.model.S3Exception)
                        software.amazon.awssdk.services.s3.model.S3Exception.builder()
                                .statusCode(400)
                                .awsErrorDetails(software.amazon.awssdk.awscore.exception.AwsErrorDetails.builder()
                                        .errorCode("RequestTimeout")
                                        .errorMessage("Your socket connection to the server was not read from")
                                        .build())
                                .build();
        RuntimeException translatedTimeout = IcebergFailures.translate(timeout, "s3://b/t");
        assertInstanceOf(AgentException.class, translatedTimeout);
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_UNAVAILABLE,
                ((AgentException) translatedTimeout).businessCode());

        software.amazon.awssdk.services.s3.model.S3Exception badReq =
                (software.amazon.awssdk.services.s3.model.S3Exception)
                        software.amazon.awssdk.services.s3.model.S3Exception.builder()
                                .statusCode(400)
                                .awsErrorDetails(software.amazon.awssdk.awscore.exception.AwsErrorDetails.builder()
                                        .errorCode("InvalidRequest")
                                        .errorMessage("Malformed")
                                        .build())
                                .build();
        RuntimeException translatedBad = IcebergFailures.translate(badReq, "s3://b/t");
        assertInstanceOf(AgentException.class, translatedBad);
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_INVALID_ARGUMENT,
                ((AgentException) translatedBad).businessCode());
    }
}
