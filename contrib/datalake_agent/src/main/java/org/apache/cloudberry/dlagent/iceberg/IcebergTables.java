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
import org.apache.cloudberry.dlagent.proto.FileContent;
import org.apache.cloudberry.dlagent.proto.FileMeta;
import org.apache.cloudberry.dlagent.proto.FilterExpr;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DeleteFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotUpdate;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.SortOrderParser;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.types.Type;
import software.amazon.awssdk.services.s3.model.S3Exception;

import javax.inject.Inject;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * The Iceberg operations on a table named by its metadata location.
 *
 * There is no catalog here.  A request names the exact version of the table
 * it is about -- the metadata file -- and the agent reads that version, never
 * "the current one": which version is current is the catalog's to say, and
 * for a Builtin table the catalog is a system table on the coordinator that
 * the agent cannot see.  A change is staged the same way.  The agent writes a
 * new metadata file next to the base and returns its location; it does not
 * publish it.  The caller makes it current by swapping its own pointer from
 * the base to the staged file, and a swap that finds the pointer moved is the
 * caller's conflict to report.
 *
 * Everything is read and written through the request's own storage
 * configuration, from a FileIO shared by the requests that send the same one
 * (FileIOCache).
 */
public final class IcebergTables {
    /** Snapshot summary keys every staged change carries. */
    public static final String OPERATION_ID = "cloudberry.operation-id";
    public static final String PAYLOAD_FINGERPRINT = "cloudberry.payload-fingerprint";
    public static final String QUERY_ID = "cloudberry.query-id";
    public static final String XID = "cloudberry.xid";
    public static final String SESSION = "cloudberry.session";
    public static final String USER = "cloudberry.user";
    /** Table properties a CreateTable records its operation_id and payload fingerprint in. */
    public static final String CREATE_OPERATION_ID = "cloudberry.create-operation-id";
    public static final String CREATE_FINGERPRINT = "cloudberry.create-fingerprint";

    private final FileIOCache fileIos;
    private final OperationClaims claims;
    private final FilterExprs filters = new FilterExprs();

    @Inject
    public IcebergTables(FileIOCache fileIos, OperationClaims claims) {
        this.fileIos = fileIos;
        this.claims = claims;
    }

    /**
     * Compact value stored inside OperationClaims so completed claims never pin
     * full TableMetadata graphs (and their snapshot history) on the heap.
     */
    private record ClaimedLocation(String metadataLocation, boolean alreadyApplied) {
    }

    /** A new table: its first metadata file, which is the table's first version. */
    public record Created(String metadataLocation, TableMetadata metadata) {
    }

    /**
     * A staged change: the new metadata file, or, when the change is already
     * part of the base, the base itself and alreadyApplied set.
     */
    public record Staged(String metadataLocation, TableMetadata metadata, boolean alreadyApplied) {
    }

    /**
     * What a staged write adds to the table.  startingSnapshotId is null when
     * the request left it absent: "current" for an append, "the version read
     * had no snapshot" for an update.
     */
    public record WriteChange(List<FileMeta> files, Long startingSnapshotId, String expectedTableUuid,
                              String operationId, AuditContext audit, Map<String, String> options) {
        public WriteChange {
            files = List.copyOf(files);
            options = Map.copyOf(options);
            audit = audit == null ? AuditContext.getDefaultInstance() : audit;
        }
    }

    // ------------------------------------------------------------------
    // Create, load, exists, drop, statistics

    /**
     * Writes the first metadata file of a new table.
     *
     * The table goes at access.tableLocation(), or, when only a metadata
     * location is given, at the directory above that file's "metadata/".  The
     * file goes at access.metadataLocation() when the caller names it, and is
     * otherwise named the way a catalog would name it.  Either way it is
     * created atomically and exclusively through ResolvingFileIO.  Creates at
     * one table location run one at a time in this process, whatever their
     * operation_id (OperationClaims.runCreate), so that two different requests
     * cannot both find the location empty and both write a table there.  A
     * retry with the same operation_id and payload finds its own first attempt
     * and is answered with it; reusing an operation_id with a different
     * payload is INVALID_ARGUMENT; anything else already there is
     * ALREADY_EXISTS.
     */
    public Created create(TableAccess access, Schema schema, PartitionSpec spec, SortOrder order,
                          Map<String, String> properties, String operationId, AuditContext audit) {
        String tableLocation = createLocation(access);
        String metadataLocation = access.metadataLocation().isEmpty()
                ? tableLocation + "/metadata/" + firstMetadataFileName(tableLocation, operationId, properties)
                : access.metadataLocation();
        Map<String, String> props = new HashMap<>(properties);
        /*
         * Version 2 only: position deletes are what UPDATE and DELETE write
         * and what segment readers apply; v1 lacks delete files and v3
         * deletion vectors are not served yet.
         */
        String requestedVersion = props.get(TableProperties.FORMAT_VERSION);
        if (requestedVersion != null && !"2".equals(requestedVersion.trim())) {
            throw AgentException.invalidArgument("format-version must be 2; got \""
                    + requestedVersion + "\"");
        }
        props.put(TableProperties.FORMAT_VERSION, "2");
        String fingerprint = createFingerprint(tableLocation, metadataLocation, schema, spec, order, props);
        if (!operationId.isEmpty()) {
            props.put(CREATE_OPERATION_ID, operationId);
            props.put(CREATE_FINGERPRINT, fingerprint);
        }
        props.putAll(auditEntries(audit));

        TableMetadata metadata;
        try {
            metadata = TableMetadata.newTableMetadata(schema, spec, order, tableLocation, props);
        } catch (IllegalArgumentException | ValidationException invalid) {
            throw AgentException.invalidArgument("cannot create the table: " + invalid.getMessage());
        }
        return withIo(access, metadataLocation, io -> {
            TableMetadata[] local = new TableMetadata[1];
            java.util.function.Supplier<ClaimedLocation> write = () -> {
                if (!operationId.isEmpty() && io.newInputFile(metadataLocation).exists()) {
                    local[0] = verifyCreatedRetry(io, metadataLocation, operationId, fingerprint);
                    return new ClaimedLocation(metadataLocation, false);
                }
                if (access.metadataLocation().isEmpty()) {
                    requireNoTableAt(io, tableLocation, metadataLocation);
                }
                try {
                    TableMetadataParser.write(metadata, io.newOutputFile(metadataLocation));
                    local[0] = TableMetadataParser.read(io, metadataLocation);
                    return new ClaimedLocation(metadataLocation, false);
                } catch (AlreadyExistsException exists) {
                    if (!operationId.isEmpty()) {
                        local[0] = verifyCreatedRetry(io, metadataLocation, operationId, fingerprint);
                        return new ClaimedLocation(metadataLocation, false);
                    }
                    throw exists;
                }
            };
            ClaimedLocation outcome = claims.runCreate(tableLocation, operationId, fingerprint, write);
            TableMetadata resolved = local[0] != null
                    ? local[0]
                    : TableMetadataParser.read(io, outcome.metadataLocation());
            return new Created(outcome.metadataLocation(), resolved);
        });
    }

    /*
     * Version 0's file name, as Iceberg's catalogs give it (see
     * StagingTableOperations.metadataFileName).  Its unique part is derived
     * from operation_id when there is one, so that a retry names the same file.
     */
    private static String firstMetadataFileName(String tableLocation, String operationId,
                                                Map<String, String> properties) {
        UUID stem = operationId.isEmpty() ? UUID.randomUUID() : nameUuid("create", tableLocation, operationId);
        try {
            return StagingTableOperations.metadataFileName(0, stem.toString(), properties);
        } catch (IllegalArgumentException unknownCodec) {
            throw AgentException.invalidArgument("cannot create the table: " + unknownCodec.getMessage());
        }
    }

    private static TableMetadata verifyCreatedRetry(FileIO io, String metadataLocation,
                                                    String operationId, String fingerprint) {
        TableMetadata existing = TableMetadataParser.read(io, metadataLocation);
        if (!operationId.equals(existing.property(CREATE_OPERATION_ID, ""))) {
            throw new AlreadyExistsException("table exists at %s", metadataLocation);
        }
        if (!fingerprint.equals(existing.property(CREATE_FINGERPRINT, ""))) {
            throw AgentException.invalidArgument("operation_id " + operationId
                    + " was already used for a different CreateTable request");
        }
        return existing;
    }

    private static String createFingerprint(String tableLocation, String metadataLocation,
                                            Schema schema, PartitionSpec spec, SortOrder order,
                                            Map<String, String> properties) {
        StringBuilder text = new StringBuilder("create\u0000")
                .append(tableLocation).append('\u0000')
                .append(metadataLocation).append('\u0000')
                .append(SchemaParser.toJson(schema)).append('\u0000')
                .append(PartitionSpecParser.toJson(spec)).append('\u0000')
                .append(SortOrderParser.toJson(order)).append('\u0000');
        new TreeMap<>(properties).forEach((k, v) ->
                text.append(k).append('=').append(v).append('\u0000'));
        return FileIOCache.sha256(text.toString());
    }

    /** Runs {@code action} on the version access.metadataLocation() names. */
    public <T> T read(TableAccess access, Function<Table, T> action) {
        String location = requireMetadataLocation(access);
        return withIo(access, location, io -> {
            // Read now: StaticTableOperations would read lazily, outside the failure translation.
            TableMetadata metadata = TableMetadataParser.read(io, location);
            return action.apply(new BaseTable(new StaticTableOperations(metadata, io), access.name()));
        });
    }

    /** Whether the metadata file is there.  Whether it is current is the caller's to know. */
    public boolean exists(TableAccess access) {
        String location = requireMetadataLocation(access);
        return withIo(access, location, io -> io.newInputFile(location).exists());
    }

    /**
     * Drops the table the metadata file describes.
     *
     * Without a catalog the agent holds no entry to remove: forgetting the
     * table is the caller's, which owns the pointer.  So a drop checks that
     * the version is the table the caller thinks it is, and with purge
     * deletes what that version reaches -- data, delete and manifest files,
     * and every metadata file in its log, itself included.  A file staged
     * from it and never committed is not in its log and stays.
     */
    public void drop(TableAccess access, boolean purge, String expectedTableUuid) {
        String location = requireMetadataLocation(access);
        requireUuid(expectedTableUuid, "DropTable");
        withIo(access, location, io -> {
            TableMetadata metadata = TableMetadataParser.read(io, location);
            if (!expectedTableUuid.equals(metadata.uuid())) {
                throw IcebergFailures.uuidMismatch(location);
            }
            if (purge) {
                purgeTableData(io, metadata);
            }
            return null;
        });
    }

    /*
     * CatalogUtil.dropTableData suppresses delete failures and only logs a
     * warning, which would let DropTable(purge=true) answer dropped=true when
     * storage refused every delete (e.g. HTTP 403).  Record the first real
     * delete failure (ignoring NotFound/404 for already-absent files) and
     * rethrow it so the caller knows purge did not finish.
     */
    private static void purgeTableData(FileIO io, TableMetadata metadata) {
        AtomicReference<RuntimeException> firstFailure = new AtomicReference<>();
        FileIO tracking = new FileIO() {
            private static final long serialVersionUID = 1L;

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
                try {
                    io.deleteFile(path);
                } catch (NotFoundException ignored) {
                    // Already gone; purge is idempotent.
                } catch (RuntimeException error) {
                    if (!isNotFound(error)) {
                        firstFailure.compareAndSet(null, error);
                    }
                    throw error;
                }
            }

            @Override
            public Map<String, String> properties() {
                return io.properties();
            }
        };
        CatalogUtil.dropTableData(tracking, metadata);
        if (firstFailure.get() != null) {
            throw firstFailure.get();
        }
    }

    private static boolean isNotFound(Throwable error) {
        for (Throwable t = error; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof NotFoundException) {
                return true;
            }
            if (t instanceof S3Exception s3 && s3.statusCode() == 404) {
                return true;
            }
        }
        return false;
    }

    // ------------------------------------------------------------------
    // Staged changes

    /** Stages an INSERT: the data files are appended to the base version. */
    public Staged stageAppend(TableAccess access, WriteChange change) {
        requireOperationId(change.operationId());
        // Fail fast before opening FileIO or reading metadata; ContentFiles checks again per file.
        for (FileMeta file : change.files()) {
            if (file.getContent() != FileContent.FILE_CONTENT_DATA) {
                throw AgentException.invalidArgument("an append adds data files only; \""
                        + file.getPath() + "\" has content " + file.getContent());
            }
        }
        String fingerprint = fingerprint("append", change);
        return stage(access, change.expectedTableUuid(), change.operationId(), fingerprint, true,
                table -> {
                    requireStartingSnapshot(table, change.startingSnapshotId(), false);
                    AppendFiles append = table.newAppend();
                    for (FileMeta file : change.files()) {
                        append.appendFile(ContentFiles.dataFile(file, ContentFiles.specFor(table, file)));
                    }
                    summarize(append, change, fingerprint);
                    append.commit();
                });
    }

    /**
     * Stages an UPDATE or DELETE: new data files and position delete files,
     * checked against what was committed since the statement's snapshot.
     *
     * The base is the version the caller holds as current, which may be newer
     * than the starting snapshot the statement was planned against.  Every
     * commit in between is checked against every data file in the starting
     * snapshot: one that removed a file from that snapshot, or added rows or
     * deletes the statement's own deletes might have had to see, makes the
     * staging fail with CONFLICT, which is the serializable answer.
     *
     * An absent starting snapshot says the statement read a version with no
     * snapshot.  Then every commit the base has is one since, and is checked:
     * a client that left it out by mistake gets a CONFLICT for any data the
     * table had, never deletes applied unchecked.
     */
    public Staged stageUpdate(TableAccess access, WriteChange change) {
        requireOperationId(change.operationId());
        String fingerprint = fingerprint("update", change);
        return stage(access, change.expectedTableUuid(), change.operationId(), fingerprint, true,
                table -> {
                    RowDelta delta = table.newRowDelta();
                    List<CharSequence> read = new ArrayList<>();
                    if (change.startingSnapshotId() != null) {
                        long starting = requireStartingSnapshot(table, change.startingSnapshotId(), true);
                        try (CloseableIterable<FileScanTask> tasks =
                                     table.newScan().useSnapshot(starting).planFiles()) {
                            tasks.forEach(task -> read.add(task.file().location()));
                        } catch (IOException error) {
                            throw new UncheckedIOException(error);
                        }
                        delta.validateFromSnapshot(starting);
                    }
                    delta.validateDataFilesExist(read)
                            /*
                             * validateDataFilesExist alone fails only when a
                             * file it names was replaced; a concurrent DELETE
                             * that removed one has to conflict too.
                             */
                            .validateDeletedFiles()
                            .validateNoConflictingDataFiles()
                            .validateNoConflictingDeleteFiles();
                    for (FileMeta file : change.files()) {
                        PartitionSpec spec = ContentFiles.specFor(table, file);
                        if (file.getContent() == FileContent.FILE_CONTENT_POSITION_DELETES) {
                            delta.addDeletes(ContentFiles.positionDeleteFile(file, spec));
                        } else {
                            delta.addRows(ContentFiles.dataFile(file, spec));
                        }
                    }
                    summarize(delta, change, fingerprint);
                    delta.commit();
                });
    }

    /** Stages a TRUNCATE: every data and delete file of the base is removed. */
    public Staged stageTruncate(TableAccess access, String expectedTableUuid, String operationId,
                                AuditContext audit) {
        requireOperationId(operationId);
        WriteChange change = new WriteChange(List.of(), null, expectedTableUuid, operationId, audit, Map.of());
        String fingerprint = fingerprint("truncate", change);
        return stage(access, expectedTableUuid, operationId, fingerprint, true, table -> {
            DeleteFiles delete = table.newDelete().deleteFromRowFilter(Expressions.alwaysTrue());
            summarize(delete, change, fingerprint);
            delete.commit();
        });
    }

    /** One column change of the kinds the access method allows. */
    public sealed interface SchemaChange {
        /** A new nullable column; the access method adds no NOT NULL column to existing rows. */
        record AddColumn(String name, Type type, String doc) implements SchemaChange { }

        record DropColumn(String name) implements SchemaChange { }

        record RenameColumn(String name, String newName) implements SchemaChange { }
    }

    /**
     * Stages ALTER TABLE ADD, DROP or RENAME COLUMN.  Columns are matched by
     * name against the base's schema and kept by field id, so data files
     * written before a rename still read; a dropped column's id is never
     * reused.  expectedSchemaId, when not negative, is the schema the
     * statement was analysed against.
     */
    public Staged stageSchemaChange(TableAccess access, String expectedTableUuid, int expectedSchemaId,
                                    List<SchemaChange> changes, String operationId) {
        requireOperationId(operationId);
        if (changes.isEmpty()) {
            throw AgentException.invalidArgument("a schema change needs at least one column change");
        }
        String fingerprint = FileIOCache.sha256("schema\u0000" + expectedSchemaId + "\u0000" + changes);
        return stage(access, expectedTableUuid, operationId, fingerprint, false, table -> {
            if (expectedSchemaId >= 0 && table.schema().schemaId() != expectedSchemaId) {
                throw IcebergFailures.conflict("the table's schema is " + table.schema().schemaId()
                        + ", not " + expectedSchemaId + " as the statement expected", null);
            }
            UpdateSchema update = table.updateSchema();
            try {
                for (SchemaChange c : changes) {
                    if (c instanceof SchemaChange.AddColumn add) {
                        update.addColumn(add.name(), add.type(), add.doc());
                    } else if (c instanceof SchemaChange.DropColumn drop) {
                        update.deleteColumn(drop.name());
                    } else if (c instanceof SchemaChange.RenameColumn rename) {
                        update.renameColumn(rename.name(), rename.newName());
                    }
                }
                update.commit();
            } catch (IllegalArgumentException | IllegalStateException | ValidationException invalid) {
                throw AgentException.invalidArgument("cannot change the schema: " + invalid.getMessage());
            }
        });
    }

    /*
     * The common half of every staged change.
     *
     * The staged file's name is derived from (table UUID, base version,
     * operation_id), so a retry -- in this process or after a restart --
     * arrives at the same name.  Before any work, a file already there is the
     * first attempt's, checked by its summary and returned; a retry that loses
     * the race to write it is answered the same way.  For snapshot-producing
     * changes, one already in the base's history is not staged again: the
     * caller committed it and is asking a second time, and the base is the
     * answer.
     */
    private Staged stage(TableAccess access, String expectedTableUuid, String operationId,
                         String fingerprint, boolean producesSnapshot, Consumer<Table> change) {
        String location = requireMetadataLocation(access);
        requireUuid(expectedTableUuid, "a staged change");
        return withIo(access, location, io -> {
            TableMetadata base = TableMetadataParser.read(io, location);
            if (!expectedTableUuid.equals(base.uuid())) {
                throw IcebergFailures.uuidMismatch(location);
            }
            TableMetadata[] local = new TableMetadata[1];
            ClaimedLocation outcome = claims.run(base.uuid(), operationId, fingerprint, location, () -> {
                if (producesSnapshot) {
                    Snapshot applied = snapshotOf(base, operationId);
                    if (applied != null) {
                        requireSamePayload(applied, operationId, fingerprint);
                        local[0] = base;
                        return new ClaimedLocation(location, true);
                    }
                }
                StagingTableOperations ops = new StagingTableOperations(base, io,
                        nameUuid("stage", base.uuid() + "\u0000" + location, operationId).toString());
                String staged = ops.stagedLocation();
                if (producesSnapshot && io.newInputFile(staged).exists()) {
                    local[0] = firstAttempt(io, staged, operationId, fingerprint);
                    return new ClaimedLocation(staged, false);
                }
                try {
                    change.accept(new BaseTable(ops, access.name()));
                } catch (AlreadyExistsException lostRace) {
                    if (producesSnapshot) {
                        local[0] = firstAttempt(io, staged, operationId, fingerprint);
                        return new ClaimedLocation(staged, false);
                    }
                    /*
                     * A schema change leaves no snapshot to carry its id;
                     * the first attempt's file is ours if it has the schema
                     * this attempt arrived at.
                     */
                    TableMetadata existing = TableMetadataParser.read(io, staged);
                    if (ops.attempted() == null
                            || !existing.schema().sameSchema(ops.attempted().schema())) {
                        throw AgentException.invalidArgument("operation_id " + operationId
                                + " was already used for a different change to this table");
                    }
                    local[0] = existing;
                    return new ClaimedLocation(staged, false);
                }
                if (ops.staged() == null) {
                    throw new IllegalStateException("the change did not commit to its staging");
                }
                local[0] = ops.staged();
                return new ClaimedLocation(ops.committedLocation(), false);
            });
            TableMetadata resolved = local[0] != null
                    ? local[0]
                    : (outcome.alreadyApplied()
                            ? base
                            : TableMetadataParser.read(io, outcome.metadataLocation()));
            return new Staged(outcome.metadataLocation(), resolved, outcome.alreadyApplied());
        });
    }

    private static TableMetadata firstAttempt(FileIO io, String staged, String operationId, String fingerprint) {
        TableMetadata existing = TableMetadataParser.read(io, staged);
        Snapshot snapshot = existing.currentSnapshot();
        if (snapshot == null || !operationId.equals(snapshot.summary().get(OPERATION_ID))) {
            throw new IllegalStateException("staged file " + staged
                    + " exists but was not written for operation_id " + operationId);
        }
        requireSamePayload(snapshot, operationId, fingerprint);
        return existing;
    }

    private static void requireSamePayload(Snapshot snapshot, String operationId, String fingerprint) {
        if (!fingerprint.equals(snapshot.summary().get(PAYLOAD_FINGERPRINT))) {
            throw AgentException.invalidArgument("operation_id " + operationId
                    + " was already used for a different change to this table");
        }
    }

    /* The snapshot in the base's current lineage that carries this operation_id, if any. */
    private static Snapshot snapshotOf(TableMetadata metadata, String operationId) {
        Snapshot snapshot = metadata.currentSnapshot();
        while (snapshot != null) {
            if (operationId.equals(snapshot.summary().get(OPERATION_ID))) {
                return snapshot;
            }
            Long parent = snapshot.parentId();
            snapshot = parent == null ? null : metadata.snapshot(parent);
        }
        return null;
    }

    // ------------------------------------------------------------------
    // Planning

    /**
     * The fragments of the version's current snapshot, a batch at a time.
     * The plan holds its FileIO lease and Iceberg's manifest iterators until
     * it is closed, streaming batches incrementally rather than buffering
     * the full scan in memory.
     */
    public FragmentPlan planFragments(TableAccess access, FilterExpr filter, long splitSize,
                                      int batchSize) {
        String location = requireMetadataLocation(access);
        FileIOCache.Lease lease = fileIos.acquire(access.fileIoProperties());
        try {
            TableMetadata metadata = TableMetadataParser.read(lease.io(), location);
            Table table = new BaseTable(new StaticTableOperations(metadata, lease.io()), access.name());
            return new FragmentPlan(table, filter, filters, splitSize, batchSize, lease, location);
        } catch (RuntimeException error) {
            lease.close();
            throw IcebergFailures.translate(error, location);
        }
    }

    /** The rewrite groups of the version's snapshot, for compaction to rewrite. */
    public List<FileGroups.Group> planFileGroups(TableAccess access, Long startingSnapshotId,
                                                 long targetSizeBytes, int minInputFiles) {
        return read(access, table -> FileGroups.plan(table, startingSnapshotId, targetSizeBytes,
                minInputFiles));
    }

    // ------------------------------------------------------------------
    // Helpers

    private <T> T withIo(TableAccess access, String location, Function<FileIO, T> action) {
        try (FileIOCache.Lease lease = fileIos.acquire(access.fileIoProperties())) {
            return action.apply(lease.io());
        } catch (RuntimeException error) {
            throw IcebergFailures.translate(error, location);
        }
    }

    private static String createLocation(TableAccess access) {
        String table = access.tableLocation();
        if (table.isEmpty()) {
            String metadata = access.metadataLocation();
            int marker = metadata.lastIndexOf("/metadata/");
            if (marker <= 0) {
                throw AgentException.invalidArgument("CreateTable needs table_location, or a"
                        + " metadata_location inside a \"metadata/\" directory to place the table by");
            }
            table = metadata.substring(0, marker);
        }
        while (table.endsWith("/") && table.length() > 1) {
            table = table.substring(0, table.length() - 1);
        }
        ResolvingFileIO.scheme(table);
        return table;
    }

    /* A table location already holding metadata is somebody's table. */
    private static void requireNoTableAt(FileIO io, String tableLocation, String ownFile) {
        SupportsPrefixOperations listing = (SupportsPrefixOperations) io;
        for (FileInfo file : listing.listPrefix(tableLocation + "/metadata/")) {
            if (file.location().endsWith(".metadata.json") && !sameFile(file.location(), ownFile)) {
                throw new AlreadyExistsException("table exists at %s", tableLocation);
            }
        }
    }

    /* Compare by metadata filename: LocalFileIO lists file:///a while a request may pass /a or file:/a. */
    private static boolean sameFile(String a, String b) {
        return a.equals(b) || a.substring(a.lastIndexOf('/')).equals(b.substring(b.lastIndexOf('/')));
    }

    private static String requireMetadataLocation(TableAccess access) {
        if (access.metadataLocation().isEmpty()) {
            throw AgentException.invalidArgument("the request names no metadata_location");
        }
        return access.metadataLocation();
    }

    private static void requireUuid(String uuid, String what) {
        if (uuid == null || uuid.isBlank()) {
            throw AgentException.invalidArgument(what + " needs expected_table_uuid, the UUID"
                    + " LoadTable returned");
        }
    }

    private static void requireOperationId(String operationId) {
        if (operationId == null || operationId.isBlank()) {
            throw AgentException.invalidArgument("a change needs an operation_id, so that a"
                    + " retry of it is applied once");
        }
    }

    /** Looks up a snapshot in this table version, failing with NOT_FOUND if absent. */
    public static Snapshot requireSnapshot(Table table, long snapshotId) {
        Snapshot snapshot = table.snapshot(snapshotId);
        if (snapshot == null) {
            throw AgentException.notFound("snapshot " + snapshotId
                    + " is not one this version of the table has");
        }
        return snapshot;
    }

    /*
     * The snapshot a write was planned against has to be one this version
     * knows (absent passes).  For updates, it must also be an ancestor of the
     * current snapshot; otherwise another engine rolled back past it.
     */
    private static Long requireStartingSnapshot(Table table, Long startingSnapshotId,
                                                boolean requireAncestor) {
        if (startingSnapshotId == null) {
            return null;
        }
        requireSnapshot(table, startingSnapshotId);
        if (requireAncestor && !isAncestor(table, startingSnapshotId)) {
            throw IcebergFailures.conflict("snapshot " + startingSnapshotId
                    + " is not an ancestor of the current snapshot", null);
        }
        return startingSnapshotId;
    }

    private static boolean isAncestor(Table table, long snapshotId) {
        Snapshot snapshot = table.currentSnapshot();
        while (snapshot != null) {
            if (snapshot.snapshotId() == snapshotId) {
                return true;
            }
            Long parent = snapshot.parentId();
            snapshot = parent == null ? null : table.snapshot(parent);
        }
        return false;
    }

    private static void summarize(SnapshotUpdate<?> update, WriteChange change, String fingerprint) {
        update.set(OPERATION_ID, change.operationId());
        update.set(PAYLOAD_FINGERPRINT, fingerprint);
        auditEntries(change.audit()).forEach(update::set);
    }

    private static Map<String, String> auditEntries(AuditContext audit) {
        Map<String, String> entries = new LinkedHashMap<>();
        if (audit == null) {
            return entries;
        }
        putIfPresent(entries, QUERY_ID, audit.getQueryId());
        putIfPresent(entries, XID, audit.getXid());
        putIfPresent(entries, SESSION, audit.getSessionId());
        putIfPresent(entries, USER, audit.getUserId());
        return entries;
    }

    private static void putIfPresent(Map<String, String> properties, String key, String value) {
        if (value != null && !value.isBlank()) {
            properties.put(key, value);
        }
    }

    /*
     * What a change is: the files in path order, the baseline snapshot, and
     * any write options.  Audit identity is left out; it says who asked, not
     * what was asked for.
     */
    static String fingerprint(String kind, WriteChange change) {
        StringBuilder text = new StringBuilder(kind).append('\u0000')
                .append(change.startingSnapshotId() == null ? "none" : change.startingSnapshotId())
                .append('\u0000');
        new TreeMap<>(change.options()).forEach((k, v) ->
                text.append(k).append('=').append(v).append('\u0000'));
        change.files().stream()
                .map(f -> f.getPath() + '\u0001' + f.getFormat() + '\u0001' + f.getFileSize()
                        + '\u0001' + f.getRecordCount() + '\u0001' + f.getContent() + '\u0001'
                        + f.getPartitionJson() + '\u0001' + (f.hasSpecId() ? f.getSpecId() : "current")
                        + '\u0001' + f.getColumnStatsList())
                .sorted()
                .forEach(f -> text.append(f).append('\u0000'));
        return FileIOCache.sha256(text.toString());
    }

    private static UUID nameUuid(String kind, String scope, String operationId) {
        return UUID.nameUUIDFromBytes((kind + '\u0000' + scope + '\u0000' + operationId)
                .getBytes(StandardCharsets.UTF_8));
    }
}
