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
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestWriter;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.aws.s3.S3FileIOAwsClientFactory;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.BulkDeletionFailureException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.io.SupportsBulkOperations;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.File;
import java.io.IOException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Stream;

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
                SCHEMA, PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of(), "create-1");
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

    /* A file of the table's, written for real: a purge has something to delete. */
    private String written(String name) throws IOException {
        Path file = dir.resolve("t1").resolve(name);
        Files.createDirectories(file.getParent());
        Files.writeString(file, "not really parquet: " + name);
        return tableLocation + "/" + name;
    }

    /* The regular files under a directory, by path relative to it. */
    private static List<String> filesUnder(Path root) throws IOException {
        if (!Files.isDirectory(root)) {
            return List.of();
        }
        try (Stream<Path> walk = Files.walk(root)) {
            return walk.filter(Files::isRegularFile).map(p -> root.relativize(p).toString()).sorted().toList();
        }
    }

    /*
     * A change committed with Iceberg's own API on a staging of the version,
     * as another engine could make one: what the agent itself refuses to
     * stage.  Returns the new version's metadata location.
     */
    private String commitDirectly(String baseLocation, Consumer<Table> change) {
        try (FileIOCache.Lease lease = ios.acquire(Map.of())) {
            TableMetadata base = TableMetadataParser.read(lease.io(), baseLocation);
            StagingTableOperations ops = new StagingTableOperations(base, lease.io(),
                    UUID.randomUUID().toString());
            change.accept(new BaseTable(ops, "t"));
            return ops.committedLocation();
        }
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
        for (String mode : List.of("write.update.mode", "write.delete.mode", "write.merge.mode")) {
            assertEquals("merge-on-read", metadata.property(mode, ""), mode);
        }
        assertNull(metadata.currentSnapshot());
        assertTrue(tables.exists(table));
    }

    /*
     * The table says how its rows are changed, merge-on-read, as its UPDATE
     * and DELETE write them, unless the request says otherwise.  The modes
     * are part of what a create is: a retry that spells out the ones it
     * would have got is the same create.
     */
    @Test
    void createDeclaresMergeOnReadUnlessTheRequestSetsAMode() {
        TableAccess first = create();
        Map<String, String> spelt = Map.of("write.update.mode", "merge-on-read",
                "write.delete.mode", "merge-on-read", "write.merge.mode", "merge-on-read");
        assertEquals(first.metadataLocation(), tables.create(new TableAccess("db.ns.t1", "", tableLocation,
                Map.of()), SCHEMA, PartitionSpec.unpartitioned(), SortOrder.unsorted(), spelt, "create-1")
                .metadataLocation(), "the same create, retried with the modes it got spelt out");

        IcebergTables.Created own = tables.create(new TableAccess("t", "", tableLocation + "-cow", Map.of()),
                SCHEMA, PartitionSpec.unpartitioned(), SortOrder.unsorted(),
                Map.of("write.delete.mode", "copy-on-write"), "create-cow");
        assertEquals("copy-on-write", own.metadata().property("write.delete.mode", ""));
        assertEquals("merge-on-read", own.metadata().property("write.update.mode", ""));
        assertEquals("merge-on-read", own.metadata().property("write.merge.mode", ""));
    }

    /* The first file follows write.metadata.compression-codec, as every later one does. */
    @Test
    void createNamesTheFirstFileForTheCompressionCodec() {
        IcebergTables.Created created = tables.create(new TableAccess("db.ns.t1", "", tableLocation, Map.of()),
                SCHEMA, PartitionSpec.unpartitioned(), SortOrder.unsorted(),
                Map.of(TableProperties.METADATA_COMPRESSION, "gzip"), "create-gz");
        assertTrue(created.metadataLocation().startsWith(tableLocation + "/metadata/00000-"),
                created.metadataLocation());
        assertTrue(created.metadataLocation().endsWith(".gz.metadata.json"), created.metadataLocation());
        assertTrue(read(created.metadataLocation()).schema().sameSchema(SCHEMA));

        AgentException unknown = assertThrows(AgentException.class, () -> tables.create(
                new TableAccess("t", "", tableLocation + "_x", Map.of()), SCHEMA, PartitionSpec.unpartitioned(),
                SortOrder.unsorted(), Map.of(TableProperties.METADATA_COMPRESSION, "no-such-codec"), ""));
        assertEquals(AgentException.Code.INVALID_ARGUMENT, unknown.code());
    }

    @Test
    void createRetriedWithTheSameOperationIdIsTheFirstCreate() {
        TableAccess first = create();
        TableAccess second = create();
        assertEquals(first.metadataLocation(), second.metadataLocation());
        assertEquals(1, metadataFiles());
    }

    /*
     * One location, one table: a create where a table already is is
     * ALREADY_EXISTS, whether it lets the agent name its file or names one
     * of its own beside the other table's.
     */
    @Test
    void createOverAnotherTableIsAlreadyExists() {
        create();
        AgentException e = assertThrows(AgentException.class, () -> tables.create(
                new TableAccess("t", "", tableLocation, Map.of()), SCHEMA, PartitionSpec.unpartitioned(),
                SortOrder.unsorted(), Map.of(), "create-2"));
        assertEquals(AgentException.Code.ALREADY_EXISTS, e.code());
        String explicit = tableLocation + "/metadata/00000-explicit.metadata.json";
        AgentException named = assertThrows(AgentException.class, () -> tables.create(
                new TableAccess("t", explicit, "", Map.of()), SCHEMA, PartitionSpec.unpartitioned(),
                SortOrder.unsorted(), Map.of(), ""));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_ALREADY_EXISTS, named.businessCode());
        AgentException both = assertThrows(AgentException.class, () -> tables.create(
                new TableAccess("t", explicit, tableLocation, Map.of()), SCHEMA, PartitionSpec.unpartitioned(),
                SortOrder.unsorted(), Map.of(), "create-3"));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_ALREADY_EXISTS, both.businessCode());
        assertEquals(1, metadataFiles());
    }

    /*
     * A metadata file the request names is created exclusively in the
     * table's own metadata directory; the same request sent again finds it.
     */
    @Test
    void createAtAMetadataFileOfItsOwn() {
        String explicit = tableLocation + "/metadata/00000-explicit.metadata.json";
        IcebergTables.Created created = tables.create(new TableAccess("t", explicit, "", Map.of()), SCHEMA,
                PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of(), "named");
        assertEquals(explicit, created.metadataLocation());
        assertEquals(tableLocation, created.metadata().location());
        assertEquals(explicit, tables.create(new TableAccess("t", explicit, "", Map.of()), SCHEMA,
                PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of(), "named").metadataLocation(),
                "the same request again is the same create");
        AgentException withoutId = assertThrows(AgentException.class, () -> tables.create(
                new TableAccess("t", explicit, "", Map.of()), SCHEMA, PartitionSpec.unpartitioned(),
                SortOrder.unsorted(), Map.of(), ""));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_ALREADY_EXISTS, withoutId.businessCode());
        assertEquals(1, metadataFiles());

        for (TableAccess elsewhere : List.of(
                new TableAccess("t", tableLocation + "/metadata/sub/00000-x.metadata.json", "", Map.of()),
                new TableAccess("t", tableLocation + "/other/00000-x.metadata.json", tableLocation, Map.of()),
                new TableAccess("t", tableLocation + "2/metadata/00000-x.metadata.json", tableLocation, Map.of()),
                new TableAccess("t", tableLocation + "/metadata/00000-x.json", "", Map.of()),
                new TableAccess("t", tableLocation + "/metadata/../metadata/00000-x.metadata.json", tableLocation,
                        Map.of()))) {
            AgentException refused = assertThrows(AgentException.class, () -> tables.create(elsewhere, SCHEMA,
                    PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of(), ""),
                    elsewhere.toString());
            assertEquals(AgentException.Code.INVALID_ARGUMENT, refused.code(), elsewhere.toString());
        }
        assertEquals(1, metadataFiles());
    }

    private Callable<String> createAt(String location, String operationId, CyclicBarrier start) {
        return () -> {
            start.await();
            return tables.create(new TableAccess("t", "", location, Map.of()), SCHEMA,
                    PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of(), operationId)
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
                    // One place, spelt three ways: one claim between them.
                    Path at = dir.resolve(table).toAbsolutePath();
                    String spelt = switch (i % 3) {
                        case 0 -> at.toUri().toString();
                        case 1 -> at.toString();
                        default -> "file://" + at + "/";
                    };
                    results.add(pool.submit(createAt(spelt, operationId, start)));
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

    /*
     * NOT_FOUND says which file is missing: the version the request names,
     * or one that version references.  A local file's own message holds its
     * bare path, not the location as the request spelt it, so which one it
     * was is decided by where the read failed.
     */
    @Test
    void notFoundSaysWhetherTheVersionOrAFileItReferencesIsMissing() throws Exception {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        String missing = tableLocation + "/metadata/00009-none.metadata.json";
        AgentException version = assertThrows(AgentException.class, () -> tables.read(at(missing), t -> t));
        assertEquals(AgentException.Code.NOT_FOUND, version.code());
        assertEquals("there is no table metadata at " + missing, version.getMessage());

        IcebergTables.Staged staged = tables.stageAppend(table,
                write(base, "op-1", null, data(tableLocation + "/data/a.parquet", 100, 10)));
        Files.delete(LocalFileIO.file(staged.snapshot().manifestListLocation()).toPath());
        AgentException referenced = assertThrows(AgentException.class,
                () -> tables.planFragments(at(staged.metadataLocation()), null, 100, 10).close());
        assertEquals(AgentException.Code.NOT_FOUND, referenced.code());
        assertEquals("a table file referenced by " + staged.metadataLocation() + " was not found",
                referenced.getMessage());
    }

    @Test
    void dropChecksTheUuidAndPurgeRemovesWhatTheVersionReaches() throws Exception {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        AgentException wrong = assertThrows(AgentException.class,
                () -> tables.drop(table, true, "00000000-0000-0000-0000-000000000000"));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_CONFLICT, wrong.businessCode());
        assertThrows(AgentException.class, () -> tables.drop(table, true, ""));

        IcebergTables.Staged staged = tables.stageAppend(table, write(base, "op-1", null,
                data(written("data/a.parquet"), 100, 10), data(written("data/b.parquet"), 100, 10)));
        long planned = staged.metadata().currentSnapshot().snapshotId();
        IcebergTables.Staged updated = tables.stageUpdate(at(staged.metadataLocation()), write(base, "op-2",
                planned, positionDeletes(written("data/d.parquet")), data(written("data/c.parquet"), 100, 10)));
        TableAccess head = at(updated.metadataLocation());
        tables.drop(head, false, base.uuid());
        assertTrue(tables.exists(head), "a drop without purge leaves the files to the caller");
        assertEquals(List.of("a.parquet", "b.parquet", "c.parquet", "d.parquet"),
                filesUnder(dir.resolve("t1/data")));

        tables.drop(head, true, base.uuid());
        assertFalse(tables.exists(head));
        assertFalse(tables.exists(table), "the purge removes the versions in the log too");
        assertEquals(List.of(), filesUnder(dir.resolve("t1")),
                "data, deletes, manifests, manifest lists and metadata are all gone");
        AgentException again = assertThrows(AgentException.class, () -> tables.drop(head, true, base.uuid()));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_NOT_FOUND, again.businessCode());
    }

    /*
     * A manifest may name any path.  The purge deletes only what is inside
     * the table's location, so a file outside it -- here a local file next
     * to the table, which could as well be one on the agent's host named by
     * an S3 table -- survives.
     */
    @Test
    void purgeLeavesFilesOutsideTheTable() throws Exception {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        String inside = written("data/in.parquet");
        Path outsideFile = dir.resolve("t1-neighbour/data/out.parquet");
        Files.createDirectories(outsideFile.getParent());
        Files.writeString(outsideFile, "somebody else's");
        String head = commitDirectly(table.metadataLocation(), t -> t.newAppend()
                .appendFile(DataFiles.builder(PartitionSpec.unpartitioned()).withPath(inside)
                        .withFormat(FileFormat.PARQUET).withFileSizeInBytes(10).withRecordCount(1).build())
                .appendFile(DataFiles.builder(PartitionSpec.unpartitioned())
                        .withPath(outsideFile.toUri().toString())
                        .withFormat(FileFormat.PARQUET).withFileSizeInBytes(10).withRecordCount(1).build())
                .commit());

        tables.drop(at(head), true, base.uuid());
        assertEquals(List.of(), filesUnder(dir.resolve("t1")));
        assertTrue(Files.exists(outsideFile), "a file outside the table's location is left alone");
    }

    /*
     * A manifest that cannot be read hides the data files it lists, so the
     * purge stops before it deletes anything, and the version stays for the
     * caller to see.
     */
    @Test
    void purgeStopsAtAManifestItCannotRead() throws Exception {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        IcebergTables.Staged staged = tables.stageAppend(table,
                write(base, "op-1", null, data(written("data/a.parquet"), 100, 10)));
        List<String> before = filesUnder(dir.resolve("t1"));
        ManifestFile manifest;
        try (FileIOCache.Lease lease = ios.acquire(Map.of())) {
            manifest = staged.metadata().currentSnapshot().allManifests(lease.io()).get(0);
        }
        Files.writeString(LocalFileIO.file(manifest.path()).toPath(), "not an Avro file");

        assertThrows(AgentException.class, () -> tables.drop(at(staged.metadataLocation()), true, base.uuid()));
        assertEquals(before, filesUnder(dir.resolve("t1")), "nothing is deleted");
        assertTrue(tables.exists(at(staged.metadataLocation())));

        // A marker is consulted only for a file that is not there; this one is, and cannot be read.
        Path marker = markerOf(staged.metadataLocation());
        Files.writeString(marker, Locations.canonical(staged.metadataLocation()));
        AgentException withMarker = assertThrows(AgentException.class,
                () -> tables.drop(at(staged.metadataLocation()), true, base.uuid()));
        assertEquals(AgentException.Code.DATA_LOSS, withMarker.code(), withMarker.getMessage());
        Files.delete(marker);
        assertEquals(before, filesUnder(dir.resolve("t1")), "nothing is deleted");
    }

    /*
     * A manifest or manifest list that is not there hides the files it
     * names.  Without a marker saying an earlier purge of the version deleted
     * them, the purge stops with NOT_FOUND, having deleted nothing.
     */
    @Test
    void purgeStopsAtAMissingFileWithoutAMarker() throws Exception {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        IcebergTables.Staged staged = tables.stageAppend(table,
                write(base, "op-1", null, data(written("data/a.parquet"), 100, 10)));
        ManifestFile manifest;
        try (FileIOCache.Lease lease = ios.acquire(Map.of())) {
            manifest = staged.metadata().currentSnapshot().allManifests(lease.io()).get(0);
        }
        Files.delete(LocalFileIO.file(manifest.path()).toPath());
        List<String> before = filesUnder(dir.resolve("t1"));

        AgentException manifestGone = assertThrows(AgentException.class,
                () -> tables.drop(at(staged.metadataLocation()), true, base.uuid()));
        assertEquals(AgentException.Code.NOT_FOUND, manifestGone.code(), manifestGone.getMessage());
        assertEquals("a table file referenced by " + staged.metadataLocation() + " was not found",
                manifestGone.getMessage());
        assertEquals(before, filesUnder(dir.resolve("t1")), "nothing is deleted");

        Files.delete(LocalFileIO.file(staged.snapshot().manifestListLocation()).toPath());
        AgentException listGone = assertThrows(AgentException.class,
                () -> tables.drop(at(staged.metadataLocation()), true, base.uuid()));
        assertEquals(AgentException.Code.NOT_FOUND, listGone.code(), listGone.getMessage());
        assertTrue(Files.exists(dir.resolve("t1/data/a.parquet")), "the data file is left");
    }

    /*
     * A purge that finds a manifest missing and then cannot find out whether
     * the marker is there reports why it could not: a 503, which the client
     * may send again, or a 403, not the missing manifest, which would read as
     * a table that will never purge.  The missing manifest is kept with it,
     * and nothing is deleted.
     */
    @Test
    void aMarkerCheckThatFailsIsWhatThePurgeReports() throws Exception {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        IcebergTables.Staged staged = tables.stageAppend(table,
                write(base, "op-1", null, data(written("data/a.parquet"), 100, 10)));
        ManifestFile manifest;
        try (FileIOCache.Lease lease = ios.acquire(Map.of())) {
            manifest = staged.metadata().currentSnapshot().allManifests(lease.io()).get(0);
        }
        Files.delete(LocalFileIO.file(manifest.path()).toPath());
        List<String> before = filesUnder(dir.resolve("t1"));

        Map<Integer, AgentException.Code> answers = Map.of(
                503, AgentException.Code.UNAVAILABLE, 403, AgentException.Code.PERMISSION_DENIED);
        for (Map.Entry<Integer, AgentException.Code> answer : answers.entrySet()) {
            try (FileIOCache.Lease lease = ios.acquire(Map.of())) {
                FileIO unanswered = new FailingMarkerChecks(lease.io(), answer.getKey());
                RuntimeException failed = assertThrows(RuntimeException.class,
                        () -> TablePurge.purge(unanswered, staged.metadata()));
                AgentException reported = assertInstanceOf(AgentException.class,
                        IcebergFailures.translate(failed, staged.metadataLocation()));
                assertEquals(answer.getValue(), reported.code(), answer.getKey() + ": " + reported.getMessage());
                assertTrue(Stream.of(failed.getSuppressed()).anyMatch(IcebergFailures::isNotFound),
                        answer.getKey() + ": the missing manifest is kept with the failure");
            }
            assertEquals(before, filesUnder(dir.resolve("t1")), answer.getKey() + ": nothing is deleted");
        }
    }

    /* A FileIO whose check for a purge marker gets the HTTP status `status` from S3. */
    private static final class FailingMarkerChecks implements FileIO {
        private final FileIO io;
        private final int status;

        FailingMarkerChecks(FileIO io, int status) {
            this.io = io;
            this.status = status;
        }

        @Override
        public InputFile newInputFile(String path) {
            InputFile file = io.newInputFile(path);
            if (!path.endsWith(TablePurge.MARKER_SUFFIX)) {
                return file;
            }
            return new InputFile() {
                @Override
                public long getLength() {
                    return file.getLength();
                }

                @Override
                public SeekableInputStream newStream() {
                    return file.newStream();
                }

                @Override
                public String location() {
                    return file.location();
                }

                @Override
                public boolean exists() {
                    throw software.amazon.awssdk.services.s3.model.S3Exception.builder()
                            .statusCode(status).message("HEAD " + path).build();
                }
            };
        }

        @Override
        public OutputFile newOutputFile(String path) {
            return io.newOutputFile(path);
        }

        @Override
        public void deleteFile(String path) {
            io.deleteFile(path);
        }

        @Override
        public Map<String, String> properties() {
            return io.properties();
        }
    }

    /*
     * A data file that cannot be deleted stops the purge with the metadata
     * all in place, so the same purge, sent again, finds every file it still
     * has to delete.
     */
    @Test
    void purgeThatCannotDeleteDataKeepsTheMetadataForARetry() throws Exception {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        IcebergTables.Staged staged = tables.stageAppend(table, write(base, "op-1", null,
                data(written("data/a.parquet"), 100, 10), data(written("data/b.parquet"), 100, 10)));
        List<String> metadataBefore = filesUnder(dir.resolve("t1/metadata"));

        try (FileIOCache.Lease lease = ios.acquire(Map.of())) {
            FileIO refusing = new RefusingBulkDeletes(lease.io());
            AgentException failed = assertThrows(AgentException.class,
                    () -> TablePurge.purge(refusing, staged.metadata()));
            assertEquals(BusinessErrorCode.BUSINESS_ERROR_UNAVAILABLE, failed.businessCode(), failed.getMessage());
            assertTrue(failed.getMessage().contains("metadata was kept"), failed.getMessage());
        }
        assertEquals(metadataBefore, filesUnder(dir.resolve("t1/metadata")), "no metadata file is deleted");

        tables.drop(at(staged.metadataLocation()), true, base.uuid());
        assertEquals(List.of(), filesUnder(dir.resolve("t1")));
    }

    /* Deletes one file of a bulk delete, and then fails, as a store that refused the rest would. */
    private static final class RefusingBulkDeletes implements SupportsBulkOperations {
        private final FileIO io;

        RefusingBulkDeletes(FileIO io) {
            this.io = io;
        }

        @Override
        public void deleteFiles(Iterable<String> paths) {
            List<String> all = new ArrayList<>();
            paths.forEach(all::add);
            io.deleteFile(all.get(0));
            throw new BulkDeletionFailureException(all.size() - 1);
        }

        @Override
        public InputFile newInputFile(String path) {
            return io.newInputFile(path);
        }

        @Override
        public OutputFile newOutputFile(String path) {
            return io.newOutputFile(path);
        }

        @Override
        public void deleteFile(String path) {
            throw new IllegalStateException("the purge deletes in bulk");
        }

        @Override
        public Map<String, String> properties() {
            return io.properties();
        }
    }

    /* Where a purge of the version at metadataLocation, a version of t1, writes its marker. */
    private Path markerOf(String metadataLocation) {
        return dir.resolve("t1/metadata").resolve(
                metadataLocation.substring(metadataLocation.lastIndexOf('/') + 1) + TablePurge.MARKER_SUFFIX);
    }

    /* Which metadata step a purge stops in. */
    private enum Stop { MANIFEST, MANIFEST_LIST, OWN_FILE }

    /*
     * A version of t1 with two snapshots -- two manifest lists, two
     * manifests, two data files -- whose purge stops in one of its metadata
     * steps, having deleted part of them.  The purge reports a failure the
     * client may retry; the same drop sent again finds the marker, deletes
     * what is left, marker included, and leaves the location free for a new
     * table.  With gc.enabled false the data files are kept throughout.
     */
    private void purgeStoppedAt(Stop stop, boolean gc) throws Exception {
        IcebergTables.Created created = tables.create(new TableAccess("t", "", tableLocation, Map.of()), SCHEMA,
                PartitionSpec.unpartitioned(), SortOrder.unsorted(),
                gc ? Map.of() : Map.of(TableProperties.GC_ENABLED, "false"), "create-1");
        TableMetadata base = created.metadata();
        IcebergTables.Staged first = tables.stageAppend(at(created.metadataLocation()),
                write(base, "op-1", null, data(written("data/a.parquet"), 100, 10)));
        IcebergTables.Staged head = tables.stageAppend(at(first.metadataLocation()),
                write(base, "op-2", null, data(written("data/b.parquet"), 100, 10)));
        TableMetadata metadata = head.metadata();
        List<String> kept = gc ? List.of() : List.of("a.parquet", "b.parquet");

        Set<String> stopAt = new HashSet<>();
        try (FileIOCache.Lease lease = ios.acquire(Map.of())) {
            switch (stop) {
                case MANIFEST -> metadata.currentSnapshot().allManifests(lease.io())
                        .forEach(manifest -> stopAt.add(manifest.path()));
                case MANIFEST_LIST -> metadata.snapshots()
                        .forEach(snapshot -> stopAt.add(snapshot.manifestListLocation()));
                case OWN_FILE -> stopAt.add(head.metadataLocation());
            }
            FailingDeletes failing = new FailingDeletes(lease.io(), stopAt::contains);
            RuntimeException failed = assertThrows(RuntimeException.class,
                    () -> TablePurge.purge(failing, metadata), stop.toString());
            assertTrue(failing.failed, stop + ": the purge stopped where it was made to");
            AgentException reported = assertInstanceOf(AgentException.class,
                    IcebergFailures.translate(failed, head.metadataLocation()));
            assertEquals(BusinessErrorCode.BUSINESS_ERROR_UNAVAILABLE, reported.businessCode(),
                    stop + ": " + reported.getMessage());
        }
        assertEquals(kept, filesUnder(dir.resolve("t1/data")), stop.toString());
        assertEquals(Locations.canonical(head.metadataLocation()),
                Files.readString(markerOf(head.metadataLocation())), stop + ": the marker names the version");
        assertTrue(tables.exists(at(head.metadataLocation())), stop.toString());

        tables.drop(at(head.metadataLocation()), true, base.uuid());
        assertEquals(List.of(), filesUnder(dir.resolve("t1/metadata")),
                stop + ": the rest of the metadata, and the marker, are gone");
        assertEquals(kept, filesUnder(dir.resolve("t1/data")), stop.toString());

        IcebergTables.Created again = tables.create(new TableAccess("t", "", tableLocation, Map.of()), SCHEMA,
                PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of(), "create-again");
        assertNotEquals(base.uuid(), again.metadata().uuid(), stop + ": a new table at the location");
    }

    @Test
    void purgeStoppedAtAManifestIsFinishedWhenSentAgain() throws Exception {
        purgeStoppedAt(Stop.MANIFEST, true);
    }

    @Test
    void purgeStoppedAtAManifestListIsFinishedWhenSentAgain() throws Exception {
        purgeStoppedAt(Stop.MANIFEST_LIST, true);
    }

    @Test
    void purgeStoppedAtTheVersionsOwnFileIsFinishedWhenSentAgain() throws Exception {
        purgeStoppedAt(Stop.OWN_FILE, true);
    }

    @Test
    void purgeWithoutGcStoppedAtAManifestIsFinishedWhenSentAgain() throws Exception {
        purgeStoppedAt(Stop.MANIFEST, false);
    }

    @Test
    void purgeWithoutGcStoppedAtAManifestListIsFinishedWhenSentAgain() throws Exception {
        purgeStoppedAt(Stop.MANIFEST_LIST, false);
    }

    /*
     * A marker of the version left by hand on a table that misses nothing is
     * never read: the purge deletes the data files as it always does, and
     * the marker last.
     */
    @Test
    void aStaleMarkerOnATableMissingNothingChangesNothing() throws Exception {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        IcebergTables.Staged staged = tables.stageAppend(table, write(base, "op-1", null,
                data(written("data/a.parquet"), 100, 10), data(written("data/b.parquet"), 100, 10)));
        Files.writeString(markerOf(staged.metadataLocation()), "left by hand");

        tables.drop(at(staged.metadataLocation()), true, base.uuid());
        assertEquals(List.of(), filesUnder(dir.resolve("t1")), "data, metadata and the marker are all gone");
    }

    /*
     * The marker goes last, once the table is gone.  A marker that cannot be
     * deleted is left: the drop succeeds, the location takes a new table,
     * and that table's purge deletes the marker with the other files no
     * version of it reaches.
     */
    @Test
    void aMarkerThatCannotBeDeletedIsLeftForTheNextPurge() throws Exception {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        IcebergTables.Staged staged = tables.stageAppend(table,
                write(base, "op-1", null, data(written("data/a.parquet"), 100, 10)));
        Path marker = markerOf(staged.metadataLocation());

        try (FileIOCache.Lease lease = ios.acquire(Map.of())) {
            FailingDeletes failing = new FailingDeletes(lease.io(),
                    path -> path.endsWith(TablePurge.MARKER_SUFFIX));
            TablePurge.purge(failing, staged.metadata());
            assertTrue(failing.failed, "the marker could not be deleted");
        }
        assertEquals(List.of("metadata/" + marker.getFileName()), filesUnder(dir.resolve("t1")),
                "everything but the marker is gone");

        IcebergTables.Created again = tables.create(new TableAccess("t", "", tableLocation, Map.of()), SCHEMA,
                PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of(), "create-again");
        tables.drop(at(again.metadataLocation()), true, again.metadata().uuid());
        assertEquals(List.of(), filesUnder(dir.resolve("t1")), "the next purge deletes the marker");
    }

    /*
     * A purge's FileIO that fails once, at the first path `fails` matches: a
     * bulk delete holding one deletes the paths before it and that path, and
     * then fails, as a store that refused the rest would; a single delete of
     * one fails outright.  Before and after that, it is the FileIO it wraps.
     */
    private static final class FailingDeletes implements SupportsPrefixOperations, SupportsBulkOperations {
        private final FileIO io;
        private final Predicate<String> fails;
        private boolean failed;

        FailingDeletes(FileIO io, Predicate<String> fails) {
            this.io = io;
            this.fails = fails;
        }

        @Override
        public void deleteFiles(Iterable<String> paths) {
            List<String> all = new ArrayList<>();
            paths.forEach(all::add);
            int at = -1;
            for (int i = 0; i < all.size() && !failed && at < 0; i++) {
                if (fails.test(all.get(i))) {
                    at = i;
                }
            }
            if (at < 0) {
                ((SupportsBulkOperations) io).deleteFiles(all);
                return;
            }
            failed = true;
            ((SupportsBulkOperations) io).deleteFiles(all.subList(0, at + 1));
            throw new BulkDeletionFailureException(Math.max(1, all.size() - at - 1));
        }

        @Override
        public void deleteFile(String path) {
            if (!failed && fails.test(path)) {
                failed = true;
                throw new RuntimeIOException(new IOException("refused"), "failed to delete %s", path);
            }
            io.deleteFile(path);
        }

        @Override
        public Iterable<FileInfo> listPrefix(String prefix) {
            return ((SupportsPrefixOperations) io).listPrefix(prefix);
        }

        @Override
        public void deletePrefix(String prefix) {
            throw new IllegalStateException("a purge deletes no prefix");
        }

        @Override
        public InputFile newInputFile(String path) {
            return io.newInputFile(path);
        }

        @Override
        public OutputFile newOutputFile(String path) {
            return io.newOutputFile(path);
        }

        @Override
        public Map<String, String> properties() {
            return io.properties();
        }
    }

    /*
     * A change staged and never made current is in no version's log.  A
     * purge deletes its metadata all the same: left in "metadata/", it would
     * make the location look taken, and a create there would be refused.
     * Its data file is not swept: nothing outside "metadata/" is.
     */
    @Test
    void purgeRemovesAStagedChangeNobodyCommitted() throws Exception {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        tables.stageAppend(table, write(base, "abandoned", null, data(written("data/a.parquet"), 100, 10)));
        assertTrue(filesUnder(dir.resolve("t1/metadata")).size() > 1);

        tables.drop(table, true, base.uuid());
        assertEquals(List.of(), filesUnder(dir.resolve("t1/metadata")),
                "the staged version, its manifest list and its manifest are gone with the base");
        assertEquals(List.of("a.parquet"), filesUnder(dir.resolve("t1/data")));

        IcebergTables.Created again = tables.create(new TableAccess("t", "", tableLocation, Map.of()), SCHEMA,
                PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of(), "create-again");
        assertNotEquals(base.uuid(), again.metadata().uuid(), "a new table at the same location");
    }

    /*
     * Versions that dropped out of the log (previous-versions-max) are in no
     * version's log either, and go too.  What is not Iceberg metadata, and
     * what is below "metadata/" rather than in it, is not the purge's.
     */
    @Test
    void purgeRemovesVersionsThatLeftTheLogAndNothingElse() throws Exception {
        IcebergTables.Created created = tables.create(new TableAccess("t", "", tableLocation, Map.of()), SCHEMA,
                PartitionSpec.unpartitioned(), SortOrder.unsorted(),
                Map.of(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1"), "create-short-log");
        String head = created.metadataLocation();
        for (int i = 0; i < 4; i++) {
            head = tables.stageAppend(at(head), write(created.metadata(), "insert-" + i, null,
                    data(written("data/f" + i + ".parquet"), 100, 10))).metadataLocation();
        }
        assertEquals(1, read(head).previousFiles().size(), "the log keeps one earlier version");
        assertEquals(5, metadataFiles());
        Files.writeString(dir.resolve("t1/metadata/notes.txt"), "the caller's");
        Path below = dir.resolve("t1/metadata/archive/00000-old.metadata.json");
        Files.createDirectories(below.getParent());
        Files.writeString(below, "{}");

        tables.drop(at(head), true, created.metadata().uuid());
        assertEquals(List.of("archive/00000-old.metadata.json", "notes.txt"), filesUnder(dir.resolve("t1/metadata")));
        assertEquals(List.of(), filesUnder(dir.resolve("t1/data")));

        // What the purge leaves does not make the location look taken.
        tables.create(new TableAccess("t", "", tableLocation, Map.of()), SCHEMA, PartitionSpec.unpartitioned(),
                SortOrder.unsorted(), Map.of(), "create-after-purge");
    }

    /* A compressed metadata file, as other engines may have written, is a table too. */
    @Test
    void aCompressedMetadataFileTakesTheLocation() throws Exception {
        Path other = dir.resolve("t1/metadata/00000-other.metadata.json.gz");
        Files.createDirectories(other.getParent());
        Files.writeString(other, "not read: its name is enough");
        AgentException e = assertThrows(AgentException.class, () -> tables.create(
                new TableAccess("t", "", tableLocation, Map.of()), SCHEMA, PartitionSpec.unpartitioned(),
                SortOrder.unsorted(), Map.of(), "create-over-gz"));
        assertEquals(AgentException.Code.ALREADY_EXISTS, e.code());
    }

    /*
     * A compressed metadata file whose header is not gzip's cannot be read,
     * as before, and the stream opened to read it is closed all the same.
     */
    @Test
    void aCompressedMetadataFileThatIsNotGzipLeavesNoStreamOpen() throws Exception {
        Path bad = dir.resolve("t1/metadata/00000-bad.metadata.json.gz");
        Files.createDirectories(bad.getParent());
        Files.writeString(bad, "not gzip at all");
        CountingStreams counting = new CountingStreams(new LocalFileIO());
        assertThrows(RuntimeIOException.class,
                () -> IcebergTables.readMetadata(counting, bad.toUri().toString()));
        assertEquals(1, counting.opened);
        assertEquals(0, counting.open, "the stream that was opened is closed");
    }

    /* A FileIO that counts the streams it opens, and those not yet closed. */
    private static final class CountingStreams implements FileIO {
        private final FileIO io;
        private int opened;
        private int open;

        CountingStreams(FileIO io) {
            this.io = io;
        }

        @Override
        public InputFile newInputFile(String path) {
            InputFile file = io.newInputFile(path);
            return new InputFile() {
                @Override
                public long getLength() {
                    return file.getLength();
                }

                @Override
                public SeekableInputStream newStream() {
                    SeekableInputStream in = file.newStream();
                    opened++;
                    open++;
                    return new SeekableInputStream() {
                        private boolean closed;

                        @Override
                        public long getPos() throws IOException {
                            return in.getPos();
                        }

                        @Override
                        public void seek(long position) throws IOException {
                            in.seek(position);
                        }

                        @Override
                        public int read() throws IOException {
                            return in.read();
                        }

                        @Override
                        public int read(byte[] buffer, int offset, int length) throws IOException {
                            return in.read(buffer, offset, length);
                        }

                        @Override
                        public void close() throws IOException {
                            if (!closed) {
                                closed = true;
                                open--;
                            }
                            in.close();
                        }
                    };
                }

                @Override
                public String location() {
                    return file.location();
                }

                @Override
                public boolean exists() {
                    return file.exists();
                }
            };
        }

        @Override
        public OutputFile newOutputFile(String path) {
            return io.newOutputFile(path);
        }

        @Override
        public void deleteFile(String path) {
            io.deleteFile(path);
        }
    }

    /*
     * A staged file's name, and a created one's, are derived from the
     * location in the one spelling the claim is keyed on.  A retry from
     * another process -- no claim to find -- that spells the base another
     * way finds the file the first attempt staged.  A create retried with
     * the table's location spelt another way finds the first one's file
     * too, and is refused for asking to record another location.
     */
    @Test
    void aRetryFindsItsFileHoweverItSpellsTheLocation() {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        IcebergTables.WriteChange change = write(base, "op-1", null, data(tableLocation + "/data/a.parquet", 100, 10));
        IcebergTables.Staged staged = tables.stageAppend(table, change);

        IcebergTables other = new IcebergTables(ios, new OperationClaims());
        String bare = LocalFileIO.file(table.metadataLocation()).getPath();
        IcebergTables.Staged respelt = other.stageAppend(at(bare), change);
        assertEquals(Locations.canonical(staged.metadataLocation()), Locations.canonical(respelt.metadataLocation()));
        assertEquals(2, metadataFiles(), "one created, one staged");

        AgentException create = assertThrows(AgentException.class, () -> other.create(new TableAccess("db.ns.t1",
                "", LocalFileIO.file(tableLocation).getPath(), Map.of()), SCHEMA, PartitionSpec.unpartitioned(),
                SortOrder.unsorted(), Map.of(), "create-1"));
        assertEquals(AgentException.Code.INVALID_ARGUMENT, create.code(), create.getMessage());
        assertTrue(create.getMessage().contains("operation_id create-1 was already used"), create.getMessage());
        assertEquals(2, metadataFiles());
    }

    /*
     * A file a write reports is checked as the request arrives: an S3 one
     * with a '?' or a '#' would be read as another object than it names.  A
     * local path is a path, and may hold either.
     */
    @Test
    void aWrittenFileOnS3WithAQueryOrFragmentIsRefused() {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        for (String path : List.of("s3://bucket/t1/data/a.parquet?x", "s3a://bucket/t1/data/a.parquet#x")) {
            AgentException append = assertThrows(AgentException.class,
                    () -> tables.stageAppend(table, write(base, "append", null, data(path, 10, 1))), path);
            assertEquals(AgentException.Code.INVALID_ARGUMENT, append.code(), path);
            assertTrue(append.getMessage().contains("'?' or a '#'"), append.getMessage());
            AgentException update = assertThrows(AgentException.class,
                    () -> tables.stageUpdate(table, write(base, "update", null, positionDeletes(path))), path);
            assertTrue(update.getMessage().contains("'?' or a '#'"), update.getMessage());
        }
        tables.stageAppend(table, write(base, "local", null, data(tableLocation + "/data/a?b#c.parquet", 10, 1)));
        assertEquals(2, metadataFiles());
    }

    /*
     * The files of a version are on the storage its metadata file is on.  A
     * local table whose metadata names an S3 manifest list -- or, among the
     * manifests Iceberg plans on its worker threads, an S3 manifest -- is
     * refused before S3 is contacted: here a listener that counts the
     * connections it is offered.  Purging such a version deletes nothing.
     */
    @Test
    void aLocalTableIsNotReadFromS3() throws Exception {
        try (ServerSocket listener = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            AtomicInteger connections = new AtomicInteger();
            Thread accepting = new Thread(() -> {
                while (true) {
                    try (Socket ignored = listener.accept()) {
                        connections.incrementAndGet();
                    } catch (IOException closed) {
                        return;
                    }
                }
            });
            accepting.setDaemon(true);
            accepting.start();
            Map<String, String> s3 = Map.of("s3.endpoint", "http://127.0.0.1:" + listener.getLocalPort(),
                    "s3.path-style-access", "true", "client.region", "us-east-1",
                    "s3.access-key-id", "key", "s3.secret-access-key", "secret");

            TableAccess table = create();
            TableMetadata base = read(table.metadataLocation());
            IcebergTables.Staged v1 = tables.stageAppend(table,
                    write(base, "insert", null, data(written("data/a.parquet"), 100, 10)));
            String localList = v1.snapshot().manifestListLocation();
            String json = Files.readString(LocalFileIO.file(v1.metadataLocation()).toPath());
            assertTrue(json.contains("\"" + localList + "\""), json);
            Path listOnS3 = dir.resolve("t1/metadata/00009-list-on-s3.metadata.json");
            Files.writeString(listOnS3, json.replace("\"" + localList + "\"",
                    "\"s3://bucket/t1/metadata/snap-1.avro\""));

            ManifestFile remote = manifestNamed("s3://bucket/t1/metadata/remote-m0.avro",
                    DataFiles.builder(PartitionSpec.unpartitioned()).withPath(tableLocation + "/data/b.parquet")
                            .withFormat(FileFormat.PARQUET).withFileSizeInBytes(10).withRecordCount(1).build());
            String manifestOnS3 = commitDirectly(v1.metadataLocation(),
                    t -> t.newFastAppend().appendManifest(remote).commit());

            List<String> before = filesUnder(dir.resolve("t1"));
            for (String version : List.of(listOnS3.toUri().toString(), manifestOnS3)) {
                TableAccess access = new TableAccess("t", version, "", s3);
                List<org.junit.jupiter.api.function.Executable> requests = new ArrayList<>(List.of(
                        () -> {
                            try (FragmentPlan plan = tables.planFragments(access, null, 100, 10)) {
                                while (plan.hasNext()) {
                                    plan.next();
                                }
                            }
                        },
                        () -> tables.planFileGroups(access, null, 1000, 1),
                        () -> tables.drop(access, true, base.uuid())));
                if (!version.equals(manifestOnS3)) {
                    // An append reads the manifest list it adds to, and leaves its manifests unread.
                    requests.add(() -> tables.stageAppend(access, write(base, "insert-2", null,
                            data(tableLocation + "/data/c.parquet", 10, 1))));
                }
                for (org.junit.jupiter.api.function.Executable request : requests) {
                    AgentException refused = assertThrows(AgentException.class, request, version);
                    assertEquals(AgentException.Code.INVALID_ARGUMENT, refused.code(), refused.getMessage());
                    assertTrue(refused.getMessage().contains(" references an S3 file s3://bucket/t1/metadata/"),
                            refused.getMessage());
                }
            }
            assertEquals(before, filesUnder(dir.resolve("t1")), "nothing was written or deleted");
            assertEquals(0, connections.get(), "S3 was contacted");
        }
    }

    /* A manifest listing one data file, written locally and named by any location. */
    private ManifestFile manifestNamed(String location, DataFile file) throws IOException {
        OutputFile local = org.apache.iceberg.Files.localOutput(dir.resolve("m-" + UUID.randomUUID() + ".avro")
                .toFile());
        OutputFile named = new OutputFile() {
            @Override
            public org.apache.iceberg.io.PositionOutputStream create() {
                return local.create();
            }

            @Override
            public org.apache.iceberg.io.PositionOutputStream createOrOverwrite() {
                return local.createOrOverwrite();
            }

            @Override
            public String location() {
                return location;
            }

            @Override
            public InputFile toInputFile() {
                return local.toInputFile();
            }
        };
        ManifestWriter<DataFile> writer = ManifestFiles.write(2, PartitionSpec.unpartitioned(), named, null);
        try (writer) {
            writer.add(file);
        }
        return writer.toManifestFile();
    }

    /*
     * The files a write reports are the table's own: one outside its
     * location -- elsewhere on the same storage, on another, or reaching out
     * of it with ".." -- is refused, by Append and Update alike.
     */
    @Test
    void filesOutsideTheTableAreRefused() {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        for (String outside : List.of(
                dir.resolve("elsewhere/a.parquet").toUri().toString(),
                tableLocation + "2/data/a.parquet",
                tableLocation + "/data/../../t2/data/a.parquet",
                "s3://bucket/t1/data/a.parquet",
                tableLocation)) {
            AgentException append = assertThrows(AgentException.class, () -> tables.stageAppend(table,
                    write(base, "append-" + outside.hashCode(), null, data(outside, 10, 1))), outside);
            assertEquals(AgentException.Code.INVALID_ARGUMENT, append.code(), outside);
            AgentException update = assertThrows(AgentException.class, () -> tables.stageUpdate(table,
                    write(base, "update-" + outside.hashCode(), null, data(outside, 10, 1))), outside);
            assertEquals(AgentException.Code.INVALID_ARGUMENT, update.code(), outside);
        }
        // Spelt another way, the table's own location is still its own.
        String spelt = dir.resolve("t1/data/a.parquet").toAbsolutePath().toString();
        tables.stageAppend(table, write(base, "append-spelt", null, data(spelt, 10, 1)));
        assertEquals(2, metadataFiles());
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

    /*
     * A change found already applied answers with its own snapshot, not with
     * whatever was committed after it.
     */
    @Test
    void anAlreadyAppliedChangeAnswersWithItsOwnSnapshot() {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        IcebergTables.WriteChange first = write(base, "op-1", null, data(tableLocation + "/data/a.parquet", 100, 10));
        IcebergTables.Staged v1 = tables.stageAppend(table, first);
        IcebergTables.Staged v2 = tables.stageAppend(at(v1.metadataLocation()),
                write(base, "op-2", null, data(tableLocation + "/data/b.parquet", 100, 10)));
        assertNotEquals(v1.snapshot().snapshotId(), v2.snapshot().snapshotId());

        for (IcebergTables answering : List.of(tables, new IcebergTables(ios, new OperationClaims()))) {
            IcebergTables.Staged again = answering.stageAppend(at(v2.metadataLocation()), first);
            assertTrue(again.alreadyApplied());
            assertEquals(v1.snapshot().snapshotId(), again.snapshot().snapshotId());
            com.google.protobuf.Struct shown = TableViews.staged(at(v2.metadataLocation()), again);
            assertEquals(Long.toString(v1.snapshot().snapshotId()),
                    shown.getFieldsOrThrow(TableViewKeys.Staged.SNAPSHOT_ID).getStringValue());
            assertEquals(Long.toString(v1.snapshot().sequenceNumber()),
                    shown.getFieldsOrThrow(TableViewKeys.Staged.SEQUENCE_NUMBER).getStringValue());
        }
    }

    /*
     * An answer a claim kept is given again only while the file it names is
     * there: after a purge, the same create and the same append run again
     * instead of answering with a file that is gone.
     */
    @Test
    void aKeptAnswerWhoseFileIsGoneRunsAgain() throws Exception {
        TableAccess first = create();
        TableMetadata base = read(first.metadataLocation());
        tables.drop(first, true, base.uuid());
        TableAccess second = create();
        assertEquals(first.metadataLocation(), second.metadataLocation(), "the same request, the same file");
        assertTrue(tables.exists(second), "written again, not answered from the claim");
        TableMetadata recreated = read(second.metadataLocation());

        IcebergTables.WriteChange change = write(recreated, "op-1", null,
                data(tableLocation + "/data/a.parquet", 100, 10));
        IcebergTables.Staged staged = tables.stageAppend(second, change);
        Files.delete(LocalFileIO.file(staged.metadataLocation()).toPath());
        IcebergTables.Staged again = tables.stageAppend(second, change);
        assertEquals(staged.metadataLocation(), again.metadataLocation());
        assertTrue(tables.exists(at(again.metadataLocation())));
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
     * An update planned against the version it is staged on has no commit
     * since to be checked against, and does not list the table to find out:
     * with the manifest it would have to read unreadable, it still stages.
     * Planned against an older snapshot, it has to read it, and cannot.
     */
    @Test
    void stagedUpdateOnTheCurrentSnapshotDoesNotListTheTable() throws Exception {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        IcebergTables.Staged v1 = tables.stageAppend(table,
                write(base, "insert", null, data(tableLocation + "/data/a.parquet", 100, 10)));
        IcebergTables.Staged v2 = tables.stageAppend(at(v1.metadataLocation()),
                write(base, "insert-2", null, data(tableLocation + "/data/b.parquet", 100, 10)));
        try (FileIOCache.Lease lease = ios.acquire(Map.of())) {
            for (ManifestFile manifest : v2.metadata().currentSnapshot().allManifests(lease.io())) {
                Files.writeString(LocalFileIO.file(manifest.path()).toPath(), "not an Avro file");
            }
        }

        IcebergTables.Staged current = tables.stageUpdate(at(v2.metadataLocation()), write(base, "delete",
                v2.snapshot().snapshotId(), positionDeletes(tableLocation + "/data/d.parquet")));
        assertEquals("1", current.snapshot().summary().get("added-delete-files"));

        AgentException older = assertThrows(AgentException.class, () -> tables.stageUpdate(
                at(v2.metadataLocation()), write(base, "delete-older", v1.snapshot().snapshotId(),
                        positionDeletes(tableLocation + "/data/d2.parquet"))));
        assertEquals(AgentException.Code.DATA_LOSS, older.code(), older.getMessage());
        assertTrue(older.getMessage().startsWith("the file " + tableLocation + "/metadata/")
                && older.getMessage().endsWith("-m0.avro of the table at " + v2.metadataLocation()
                        + " is not a readable Avro file: it is corrupt or cut short"), older.getMessage());
    }

    /*
     * A manifest list cut short is as unreadable as one that is not Avro at
     * all, and reads the same way every time: DATA_LOSS, naming it, and
     * nothing is purged on its word.
     */
    @Test
    void aManifestListCutShortIsDataLoss() throws Exception {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        IcebergTables.Staged staged = tables.stageAppend(table,
                write(base, "insert", null, data(written("data/a.parquet"), 100, 10)));
        String list = staged.snapshot().manifestListLocation();
        Path listFile = LocalFileIO.file(list).toPath();
        Files.write(listFile, java.util.Arrays.copyOf(Files.readAllBytes(listFile), 64));
        List<String> before = filesUnder(dir.resolve("t1"));

        AgentException plan = assertThrows(AgentException.class,
                () -> tables.planFragments(at(staged.metadataLocation()), null, 100, 10).close());
        assertEquals(AgentException.Code.DATA_LOSS, plan.code(), plan.getMessage());
        assertEquals("the file " + list + " of the table at " + staged.metadataLocation()
                + " is not a readable Avro file: it is corrupt or cut short", plan.getMessage());
        AgentException purge = assertThrows(AgentException.class,
                () -> tables.drop(at(staged.metadataLocation()), true, base.uuid()));
        assertEquals(AgentException.Code.DATA_LOSS, purge.code(), purge.getMessage());
        assertEquals(before, filesUnder(dir.resolve("t1")), "nothing is deleted");
    }

    /*
     * An update conflicts with a commit made since its snapshot that
     * replaced a data file it read -- a compaction's rewrite, an overwrite --
     * or that added position deletes against one: the rows its own deletes
     * name may have moved, or be deleted already.
     */
    @Test
    void stagedUpdateConflictsWithARewriteOrNewDeletesOfAFileItRead() {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        String a = tableLocation + "/data/a.parquet";
        IcebergTables.Staged v1 = tables.stageAppend(table, write(base, "insert", null, data(a, 100, 10)));
        long planned = v1.snapshot().snapshotId();
        DataFile read = DataFiles.builder(PartitionSpec.unpartitioned()).withPath(a)
                .withFormat(FileFormat.PARQUET).withFileSizeInBytes(100).withRecordCount(10).build();
        DataFile compacted = DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath(tableLocation + "/data/a2.parquet")
                .withFormat(FileFormat.PARQUET).withFileSizeInBytes(100).withRecordCount(10).build();
        DeleteFile theirs = FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned()).ofPositionDeletes()
                .withPath(tableLocation + "/data/theirs.parquet").withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(10).withRecordCount(1).withReferencedDataFile(a).build();

        Map<String, String> since = new java.util.LinkedHashMap<>();
        since.put("rewrite", commitDirectly(v1.metadataLocation(),
                t -> t.newRewrite().deleteFile(read).addFile(compacted).commit()));
        since.put("overwrite", commitDirectly(v1.metadataLocation(),
                t -> t.newOverwrite().deleteFile(read).addFile(compacted).commit()));
        since.put("position deletes", commitDirectly(v1.metadataLocation(),
                t -> t.newRowDelta().addDeletes(theirs).commit()));
        since.forEach((kind, head) -> {
            AgentException conflict = assertThrows(AgentException.class, () -> tables.stageUpdate(at(head),
                    write(base, "after-" + kind, planned, positionDeletes(tableLocation + "/data/d.parquet"))), kind);
            assertEquals(BusinessErrorCode.BUSINESS_ERROR_CONFLICT, conflict.businessCode(), kind);
            assertEquals(AgentException.Code.ABORTED, conflict.code(), kind);
        });
    }

    /*
     * A change Iceberg refuses for what the table is -- position deletes in a
     * format-version 1 table, written by another engine -- is the table's
     * precondition, not a fault of the agent's.
     */
    @Test
    void aChangeTheTableCannotTakeIsFailedPrecondition() {
        String v1 = dir.toUri() + "v1";
        String location = v1 + "/metadata/00000-v1.metadata.json";
        try (FileIOCache.Lease lease = ios.acquire(Map.of())) {
            StagingTableOperations.writeNew(lease.io(), TableMetadata.newTableMetadata(SCHEMA,
                    PartitionSpec.unpartitioned(), SortOrder.unsorted(), v1, Map.of("format-version", "1")), location);
        }
        TableMetadata base = read(location);
        AgentException refused = assertThrows(AgentException.class, () -> tables.stageUpdate(at(location),
                write(base, "delete", null, positionDeletes(v1 + "/data/d.parquet"))));
        assertEquals(AgentException.Code.FAILED_PRECONDITION, refused.code(), refused.getMessage());
        assertTrue(refused.getMessage().startsWith("the table at " + location + " cannot take this change: "),
                refused.getMessage());
    }

    /*
     * A deletion vector -- format version 3's position deletes, in a Puffin
     * file -- is not something a reader of the contract applies yet: a plan
     * that met one is UNIMPLEMENTED, not a plan without those deletes, nor
     * an internal error.
     */
    @Test
    void deletionVectorsAreUnimplemented() {
        String v3 = dir.toUri() + "v3";
        String location = v3 + "/metadata/00000-v3.metadata.json";
        try (FileIOCache.Lease lease = ios.acquire(Map.of())) {
            StagingTableOperations.writeNew(lease.io(), TableMetadata.newTableMetadata(SCHEMA,
                    PartitionSpec.unpartitioned(), SortOrder.unsorted(), v3, Map.of("format-version", "3")), location);
        }
        String a = v3 + "/data/a.parquet";
        String appended = commitDirectly(location, t -> t.newAppend().appendFile(DataFiles
                .builder(PartitionSpec.unpartitioned()).withPath(a).withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(100).withRecordCount(10).build()).commit());
        DeleteFile vector = FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned()).ofPositionDeletes()
                .withPath(v3 + "/data/a-dv.puffin").withFormat(FileFormat.PUFFIN).withFileSizeInBytes(64)
                .withRecordCount(1).withReferencedDataFile(a).withContentOffset(4).withContentSizeInBytes(40)
                .build();
        String head = commitDirectly(appended, t -> t.newRowDelta().addDeletes(vector).commit());

        AgentException plan = assertThrows(AgentException.class, () -> {
            try (FragmentPlan fragments = tables.planFragments(at(head), null, 1000, 10)) {
                while (fragments.hasNext()) {
                    fragments.next();
                }
            }
        });
        assertEquals(AgentException.Code.UNIMPLEMENTED, plan.code(), plan.getMessage());
        assertTrue(plan.getMessage().contains("deletion vectors (Iceberg format version 3)"), plan.getMessage());
        AgentException groups = assertThrows(AgentException.class, () -> tables.planFileGroups(at(head), null,
                1000, 1));
        assertEquals(AgentException.Code.UNIMPLEMENTED, groups.code(), groups.getMessage());
    }

    /*
     * The same snapshot planned twice gives the same groups, whatever order
     * Iceberg's parallel planning of several manifests hands the files over
     * in: partitions and the files in them go in a fixed order, the files'.
     */
    @Test
    void fileGroupsOfOneSnapshotAreTheSameEveryTime() {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        String head = table.metadataLocation();
        // Several manifests, each listing its files against the order of their paths.
        for (int m = 0; m < 4; m++) {
            List<FileMeta> files = new ArrayList<>();
            for (int i = 4; i >= 0; i--) {
                files.add(data(tableLocation + "/data/f" + (4 - m) + "-" + i + ".parquet", 300, 1));
            }
            head = tables.stageAppend(at(head), new IcebergTables.WriteChange(files, null, base.uuid(),
                    "insert-" + m, null, Map.of())).metadataLocation();
        }
        List<FileGroups.Group> first = tables.planFileGroups(at(head), null, 1000, 2);
        List<String> paths = first.stream().flatMap(g -> g.dataFiles().stream())
                .map(f -> f.location()).toList();
        assertEquals(paths.stream().sorted().toList(), paths, "packed in the order of the files' paths");
        assertEquals(List.of(3, 3, 3, 3, 3, 3, 2), first.stream().map(g -> g.dataFiles().size()).toList());
        for (int again = 0; again < 5; again++) {
            List<FileGroups.Group> next = tables.planFileGroups(at(head), null, 1000, 2);
            assertEquals(first.stream().map(FileGroups.Group::groupId).toList(),
                    next.stream().map(FileGroups.Group::groupId).toList());
            assertEquals(paths, next.stream().flatMap(g -> g.dataFiles().stream()).map(f -> f.location()).toList());
        }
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

    /* id = value, on the table's id column. */
    private static FilterExpr idIs(long value) {
        return FilterExpr.newBuilder().setOp(FilterExpr.Op.EQ).setFieldId(1)
                .addLiterals(TypedValue.newBuilder().setI64(value)).build();
    }

    /* id = 0 OR id = 1 OR ... OR id = n - 1, as one node: 1 + n nodes, two levels. */
    static FilterExpr flatOr(int n) {
        FilterExpr.Builder or = FilterExpr.newBuilder().setOp(FilterExpr.Op.OR);
        for (int i = 0; i < n; i++) {
            or.addChildren(FilterExpr.newBuilder().setOp(FilterExpr.Op.EQ).setFieldId(1)
                    .addLiterals(TypedValue.newBuilder().setI64(i)));
        }
        return or.build();
    }

    /* id = 1 AND (id = 2 OR (id = 3 AND ...)), `levels` levels deep. */
    static FilterExpr alternating(int levels) {
        FilterExpr node = FilterExpr.newBuilder().setOp(FilterExpr.Op.EQ).setFieldId(1)
                .addLiterals(TypedValue.newBuilder().setI64(levels)).build();
        for (int level = levels - 1; level >= 1; level--) {
            node = FilterExpr.newBuilder().setOp(level % 2 == 1 ? FilterExpr.Op.AND : FilterExpr.Op.OR)
                    .addChildren(FilterExpr.newBuilder().setOp(FilterExpr.Op.EQ).setFieldId(1)
                            .addLiterals(TypedValue.newBuilder().setI64(level)))
                    .addChildren(node).build();
        }
        return node;
    }

    static int depth(FilterExpr filter) {
        int below = 0;
        for (FilterExpr child : filter.getChildrenList()) {
            below = Math.max(below, depth(child));
        }
        return below + 1;
    }

    /*
     * On an unpartitioned table a fragment's residual is the whole filter.
     * A flat OR of many values, or an AND and OR nested as deep as a filter
     * may be, comes back in every fragment no deeper than it was sent, so
     * every batch parses with protobuf's default limit of 100 levels.
     */
    @Test
    void wideAndDeepFiltersPlanIntoBatchesTheClientCanParse() throws Exception {
        TableAccess table = create();
        TableMetadata base = read(table.metadataLocation());
        String head = tables.stageAppend(table, write(base, "insert", null,
                data(tableLocation + "/data/a.parquet", 100, 10),
                data(tableLocation + "/data/b.parquet", 100, 10),
                data(tableLocation + "/data/c.parquet", 100, 10))).metadataLocation();

        for (FilterExpr filter : List.of(flatOr(110), flatOr(500), flatOr(FilterExprs.MAX_FILTER_NODES - 1),
                alternating(FilterExprs.MAX_FILTER_DEPTH))) {
            String which = filter.getOp() + " of " + filter.getChildrenCount() + ", " + depth(filter) + " deep";
            int fragments = 0;
            try (FragmentPlan plan = tables.planFragments(at(head), filter, 1000, 2)) {
                while (plan.hasNext()) {
                    FragmentBatch batch = plan.next();
                    assertEquals(batch, FragmentBatch.parseFrom(batch.toByteArray()), which);
                    for (Fragment fragment : batch.getFragmentsList()) {
                        assertEquals(filter, fragment.getResidual(),
                                which + ": the residual is the filter as sent");
                        fragments++;
                    }
                }
            }
            assertEquals(3, fragments, which);
        }
        assertEquals(0, ios.activeLeases());
    }

    /*
     * A filter deeper or larger than the agent takes is refused as the
     * request arrives, and the plan returns its FileIO lease -- whatever
     * stops it, an Error included.
     */
    @Test
    void aFilterPastTheLimitsIsRefusedAndAFailedPlanReturnsItsLease() {
        TableAccess table = create();
        for (FilterExpr filter : List.of(flatOr(FilterExprs.MAX_FILTER_NODES),
                alternating(FilterExprs.MAX_FILTER_DEPTH + 1))) {
            AgentException refused = assertThrows(AgentException.class,
                    () -> tables.planFragments(table, filter, 1000, 2));
            assertEquals(AgentException.Code.INVALID_ARGUMENT, refused.code(), refused.getMessage());
            assertTrue(refused.getMessage().contains(filter.getChildrenCount() > 2
                    ? "10000" : "64"), refused.getMessage());
            assertEquals(0, ios.activeLeases(), refused.getMessage());
        }

        TableAccess failing = new TableAccess("t", "s3://bucket/t/metadata/00000-x.metadata.json", "",
                Map.of("s3.client-factory-impl", ErringClientFactory.class.getName()));
        assertThrows(InjectedError.class, () -> tables.planFragments(failing, idIs(7), 1000, 2));
        assertEquals(0, ios.activeLeases(), "a plan stopped by an Error returns its lease too");
    }

    /* What ErringClientFactory throws: an Error, which no catch of RuntimeException takes. */
    static final class InjectedError extends Error {
        private static final long serialVersionUID = 1L;

        InjectedError() {
            super("injected by the test");
        }
    }

    /* An S3 client factory S3FileIO loads by name, which fails with an Error as it is set up. */
    public static final class ErringClientFactory implements S3FileIOAwsClientFactory {
        private static final long serialVersionUID = 1L;

        public ErringClientFactory() {
        }

        @Override
        public void initialize(Map<String, String> properties) {
            throw new InjectedError();
        }

        @Override
        public S3Client s3() {
            throw new InjectedError();
        }

        @Override
        public S3AsyncClient s3Async() {
            throw new InjectedError();
        }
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

    /*
     * A local location's path is taken as it is, never decoded.  Iceberg
     * writes a partition value into a directory name encoded -- a/b as
     * "name=a%2Fb" -- and Hadoop's Path creates the directory under that
     * very name: the agent reads that file and purges it, and does not look
     * for it under name=a/b.  A name with a space is a name too.
     */
    @Test
    void aLocalFileIsTheFileItsPathNames() throws Exception {
        PartitionSpec byName = PartitionSpec.builderFor(SCHEMA).identity("name").build();
        IcebergTables.Created created = tables.create(new TableAccess("t", "", tableLocation, Map.of()), SCHEMA,
                byName, SortOrder.unsorted(), Map.of(), "create-partitioned");
        String encoded = written("data/name=a%2Fb/f.parquet");
        String spaced = written("data/name=a b/g.parquet");
        String head = commitDirectly(created.metadataLocation(), t -> t.newAppend()
                .appendFile(DataFiles.builder(byName).withPath(encoded).withPartitionPath("name=a%2Fb")
                        .withFormat(FileFormat.PARQUET).withFileSizeInBytes(10).withRecordCount(1).build())
                .appendFile(DataFiles.builder(byName).withPath(spaced).withPartitionPath("name=a+b")
                        .withFormat(FileFormat.PARQUET).withFileSizeInBytes(10).withRecordCount(1).build())
                .commit());

        List<String> planned = new ArrayList<>();
        try (FragmentPlan plan = tables.planFragments(at(head), null, 1000, 10)) {
            plan.forEachRemaining(batch -> batch.getFragmentsList()
                    .forEach(fragment -> planned.add(fragment.getDataFilePath())));
        }
        assertEquals(Stream.of(encoded, spaced).sorted().toList(), planned.stream().sorted().toList());
        try (FileIOCache.Lease lease = ios.acquire(Map.of())) {
            for (String path : planned) {
                InputFile file = lease.io().newInputFile(path);
                assertTrue(file.exists(), path);
                try (var in = file.newStream()) {
                    String content = new String(in.readAllBytes(), StandardCharsets.UTF_8);
                    assertTrue(content.startsWith("not really parquet"), path);
                }
            }
        }

        tables.drop(at(head), true, created.metadata().uuid());
        assertEquals(List.of(), filesUnder(dir.resolve("t1")), "the files under both names are gone");

        // One file, however its location is spelt, and as listed.
        Path odd = dir.resolve("x/a%2Fb");
        Files.createDirectories(odd.getParent());
        Files.writeString(odd, "odd");
        String bare = odd.toAbsolutePath().toString();
        assertTrue(bare.endsWith("/x/a%2Fb"), bare);
        assertEquals(new File(bare), LocalFileIO.file("file://" + bare));
        assertEquals(new File(bare), LocalFileIO.file("file:" + bare));
        assertEquals(new File(bare), LocalFileIO.file(bare));
        assertEquals(Locations.canonical(bare), Locations.canonical("file://" + bare));
        LocalFileIO local = new LocalFileIO();
        assertTrue(local.newInputFile("file://" + bare).exists());
        assertFalse(local.newInputFile("file://" + odd.getParent().toAbsolutePath() + "/a/b").exists());
        List<String> listed = new ArrayList<>();
        local.listPrefix(odd.getParent().toAbsolutePath() + "/").forEach(info -> listed.add(info.location()));
        assertEquals(List.of("file://" + bare), listed, "listed as it is, not encoded");
        assertTrue(local.newInputFile(listed.get(0)).exists(), "a listed location names the file listed");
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

    /*
     * A failure is classified by what it is, where it is thrown: credentials
     * that could not be loaded and local files the agent may not touch are
     * the configuration's, and sending the request again cannot help; the
     * network and timeouts may; a 409 is a race to retry, not a file that
     * exists; a ValidationException that reaches the translation is the
     * request's.  None of the messages carries a location's secrets.
     */
    @Test
    void failuresAreClassifiedByWhatTheyAre() {
        String secretLocation = "s3://AKIAEXAMPLE:SECRETVALUE@bucket/t?X-Amz-Signature=SIGNATURE#frag";
        Map<RuntimeException, AgentException.Code> cases = new java.util.LinkedHashMap<>();
        cases.put(software.amazon.awssdk.core.exception.SdkClientException.create(
                "Unable to load credentials from any of the providers in the chain"),
                AgentException.Code.PERMISSION_DENIED);
        cases.put(software.amazon.awssdk.core.exception.SdkClientException.create(
                "Unable to execute HTTP request", new ConnectException("Connection refused")),
                AgentException.Code.UNAVAILABLE);
        cases.put(software.amazon.awssdk.core.exception.ApiCallTimeoutException.create(1000),
                AgentException.Code.UNAVAILABLE);
        cases.put(new RuntimeIOException(new AccessDeniedException("/data/t/metadata")),
                AgentException.Code.PERMISSION_DENIED);
        cases.put(new RuntimeIOException(new IOException("disk on fire")), AgentException.Code.UNAVAILABLE);
        cases.put((software.amazon.awssdk.services.s3.model.S3Exception)
                software.amazon.awssdk.services.s3.model.S3Exception.builder().statusCode(409)
                        .awsErrorDetails(software.amazon.awssdk.awscore.exception.AwsErrorDetails.builder()
                                .errorCode("ConditionalRequestConflict").build()).build(),
                AgentException.Code.UNAVAILABLE);
        cases.put(new ValidationException("Cannot find field 'x'"), AgentException.Code.INVALID_ARGUMENT);
        cases.put(new ValidationException("Found conflicting files that can contain records"),
                AgentException.Code.INVALID_ARGUMENT);
        cases.forEach((error, expected) -> {
            RuntimeException translated = IcebergFailures.translate(error, secretLocation);
            AgentException agent = assertInstanceOf(AgentException.class, translated, error.toString());
            assertEquals(expected, agent.code(), error.toString());
            assertFalse(agent.getMessage().contains("SECRETVALUE"), agent.getMessage());
            assertFalse(agent.getMessage().contains("SIGNATURE"), agent.getMessage());
        });
    }

    /* A file at a metadata location that is JSON but not table metadata is the request's mistake. */
    @Test
    void aFileThatIsNotTableMetadataIsInvalidArgument() throws Exception {
        Path notMetadata = dir.resolve("t9/metadata/00000-x.metadata.json");
        Files.createDirectories(notMetadata.getParent());
        Files.writeString(notMetadata, "{\"hello\": \"world\"}");
        AgentException e = assertThrows(AgentException.class,
                () -> tables.read(at(notMetadata.toUri().toString()), t -> t));
        assertEquals(AgentException.Code.INVALID_ARGUMENT, e.code(), e.getMessage());
        AgentException name = assertThrows(AgentException.class,
                () -> tables.read(at(tableLocation + "/metadata/00000-x.json"), t -> t));
        assertEquals(AgentException.Code.INVALID_ARGUMENT, name.code(), name.getMessage());
    }

    /*
     * A metadata file is written whole or not at all: a stream whose write
     * stops part-way, whatever stops it, publishes nothing when closed.
     */
    @Test
    void aWriteThatStopsPartWayPublishesNothing() throws Exception {
        LocalFileIO local = new LocalFileIO();
        String target = dir.resolve("partial/00001-x.metadata.json").toUri().toString();
        assertThrows(IndexOutOfBoundsException.class, () -> {
            try (var out = local.newOutputFile(target).create()) {
                out.write("{\"format-version\"".getBytes(StandardCharsets.UTF_8));
                out.write(new byte[1], 0, 5);
            }
        });
        assertFalse(local.newInputFile(target).exists());
        assertEquals(List.of(), filesUnder(dir.resolve("partial")), "no temporary file is left either");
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
