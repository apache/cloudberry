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

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.cloudberry.dlagent.error.AgentException;
import org.apache.cloudberry.dlagent.proto.AuditContext;
import org.apache.cloudberry.dlagent.proto.BusinessErrorCode;
import org.apache.cloudberry.dlagent.proto.FileContent;
import org.apache.cloudberry.dlagent.proto.FileMeta;
import org.apache.cloudberry.dlagent.proto.FilterExpr;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.RowLevelOperationMode;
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
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.util.JsonUtil;

import javax.inject.Inject;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.zip.GZIPInputStream;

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
 * (FileIOCache), and only on the storage the version's metadata file is on
 * (VersionFileIO).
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
     * part of the base, the base itself and alreadyApplied set.  snapshot is
     * the change's own: the staged version's current snapshot, or the one in
     * the base that carries the operation_id, which commits made since may
     * have followed.
     */
    public record Staged(String metadataLocation, TableMetadata metadata, boolean alreadyApplied,
                         Snapshot snapshot) {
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
     * file goes at access.metadataLocation() when the caller names it, which
     * has to be a *.metadata.json directly in the table's "metadata/", and is
     * otherwise named the way a catalog would name it.  Either way it is
     * created atomically and exclusively through ResolvingFileIO.
     *
     * A location holds one table: one whose "metadata/" already holds a
     * metadata file other than this request's own is ALREADY_EXISTS, however
     * the new file is named.  Creates at one table location run one at a
     * time in this process, whatever their operation_id and however the
     * location is spelt (OperationClaims.runCreate), so that two different
     * requests cannot both find the location empty and both write a table
     * there.  A retry with the same operation_id and payload finds its own
     * first attempt and is answered with it; reusing an operation_id with a
     * different payload is INVALID_ARGUMENT; anything else already there is
     * ALREADY_EXISTS.
     *
     * The table declares the merge-on-read write modes, which is how its
     * UPDATE and DELETE are written (position deletes), unless the request
     * sets them.  Who asked for the table -- the request's AuditContext -- is
     * not recorded in it: a table's properties are carried by every later
     * version, where they would say this statement made each of them.  It is
     * in the request's DEBUG log line, as every request's is, and each staged
     * change records its own in its snapshot summary.
     */
    public Created create(TableAccess access, Schema schema, PartitionSpec spec, SortOrder order,
                          Map<String, String> properties, String operationId) {
        String tableLocation = createLocation(access);
        String metadataLocation = access.metadataLocation().isEmpty()
                ? tableLocation + "/metadata/" + firstMetadataFileName(tableLocation, operationId, properties)
                : requireInMetadataDirectory(tableLocation, access.metadataLocation());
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
        // Before the fingerprint: they are part of what is created, however the request got them.
        for (String mode : List.of(TableProperties.UPDATE_MODE, TableProperties.DELETE_MODE,
                TableProperties.MERGE_MODE)) {
            props.putIfAbsent(mode, RowLevelOperationMode.MERGE_ON_READ.modeName());
        }
        String fingerprint = createFingerprint(tableLocation, metadataLocation, schema, spec, order, props);
        if (!operationId.isEmpty()) {
            props.put(CREATE_OPERATION_ID, operationId);
            props.put(CREATE_FINGERPRINT, fingerprint);
        }

        TableMetadata metadata;
        try {
            metadata = TableMetadata.newTableMetadata(schema, spec, order, tableLocation, props);
        } catch (IllegalArgumentException | ValidationException invalid) {
            throw AgentException.invalidArgument("cannot create the table: " + invalid.getMessage());
        }
        return withIo(access, metadataLocation, io -> {
            TableMetadata[] local = new TableMetadata[1];
            Supplier<ClaimedLocation> write = () -> {
                if (!operationId.isEmpty() && io.newInputFile(metadataLocation).exists()) {
                    local[0] = verifyCreatedRetry(io, metadataLocation, operationId, fingerprint);
                    return new ClaimedLocation(metadataLocation, false);
                }
                requireNoTableAt(io, tableLocation, metadataLocation);
                try {
                    StagingTableOperations.writeNew(io, metadata, metadataLocation);
                    local[0] = readMetadata(io, metadataLocation);
                    return new ClaimedLocation(metadataLocation, false);
                } catch (AlreadyExistsException exists) {
                    if (!operationId.isEmpty()) {
                        local[0] = verifyCreatedRetry(io, metadataLocation, operationId, fingerprint);
                        return new ClaimedLocation(metadataLocation, false);
                    }
                    throw exists;
                }
            };
            ClaimedLocation outcome = claims.runCreate(Locations.canonical(tableLocation), operationId,
                    fingerprint, write, claimed -> io.newInputFile(claimed.metadataLocation()).exists());
            TableMetadata resolved = local[0] != null
                    ? local[0]
                    : readMetadata(io, outcome.metadataLocation());
            return new Created(outcome.metadataLocation(), resolved);
        });
    }

    /*
     * Version 0's file name, as Iceberg's catalogs give it (see
     * StagingTableOperations.metadataFileName).  Its unique part is derived
     * from operation_id when there is one, so that a retry names the same
     * file, and from the location in the one spelling the create's claim is
     * keyed on: a retry that spells the location another way finds the first
     * attempt's file too, and is answered by whether its payload is the same.
     */
    private static String firstMetadataFileName(String tableLocation, String operationId,
                                                Map<String, String> properties) {
        UUID stem = operationId.isEmpty()
                ? UUID.randomUUID()
                : nameUuid("create", Locations.canonical(tableLocation), operationId);
        try {
            return StagingTableOperations.metadataFileName(0, stem.toString(), properties);
        } catch (IllegalArgumentException unknownCodec) {
            throw AgentException.invalidArgument("cannot create the table: " + unknownCodec.getMessage());
        }
    }

    private static TableMetadata verifyCreatedRetry(FileIO io, String metadataLocation,
                                                    String operationId, String fingerprint) {
        TableMetadata existing = readMetadata(io, metadataLocation);
        if (!operationId.equals(existing.property(CREATE_OPERATION_ID, ""))) {
            throw new AlreadyExistsException("table exists at %s", Locations.redact(metadataLocation));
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
            TableMetadata metadata = readMetadata(io, location);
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
     * deletes what that version reaches inside the table's location -- data,
     * delete and manifest files, and every metadata file in its log, itself
     * included -- and then the metadata files no version reaches that are
     * left in the table's "metadata/": a change staged and never committed,
     * and versions that dropped out of the log (TablePurge).
     */
    public void drop(TableAccess access, boolean purge, String expectedTableUuid) {
        String location = requireMetadataLocation(access);
        requireUuid(expectedTableUuid, "DropTable");
        withIo(access, location, io -> {
            TableMetadata metadata = readMetadata(io, location);
            if (!expectedTableUuid.equals(metadata.uuid())) {
                throw IcebergFailures.uuidMismatch(location);
            }
            if (purge) {
                TablePurge.purge(io, metadata);
            }
            return null;
        });
    }

    // ------------------------------------------------------------------
    // Staged changes

    /**
     * Stages an INSERT: the data files are appended to the base version.
     * Each has to be inside the table's location (Locations.TableRoot).
     */
    public Staged stageAppend(TableAccess access, WriteChange change) {
        requireOperationId(change.operationId());
        // Fail fast before opening FileIO or reading metadata; ContentFiles checks again per file.
        for (FileMeta file : change.files()) {
            Locations.requireNoQueryOrFragment(file.getPath());
            if (file.getContent() != FileContent.FILE_CONTENT_DATA) {
                throw AgentException.invalidArgument("an append adds data files only; \""
                        + Locations.redact(file.getPath()) + "\" has content " + file.getContent());
            }
        }
        String fingerprint = fingerprint("append", change);
        return stage(access, change.expectedTableUuid(), change.operationId(), fingerprint,
                table -> {
                    requireInside(table, change.files());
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
     *
     * The files have to be inside the table's location, as an append's do.
     */
    public Staged stageUpdate(TableAccess access, WriteChange change) {
        requireOperationId(change.operationId());
        for (FileMeta file : change.files()) {
            Locations.requireNoQueryOrFragment(file.getPath());
        }
        String fingerprint = fingerprint("update", change);
        return stage(access, change.expectedTableUuid(), change.operationId(), fingerprint,
                table -> {
                    requireInside(table, change.files());
                    RowDelta delta = table.newRowDelta();
                    List<CharSequence> read = new ArrayList<>();
                    if (change.startingSnapshotId() != null) {
                        long starting = requireStartingSnapshot(table, change.startingSnapshotId(), true);
                        /*
                         * The files the statement read are checked against
                         * the commits made since its snapshot.  When that
                         * snapshot is the base's current one there are none,
                         * and listing every file of the table would be the
                         * whole cost of checking nothing.
                         */
                        if (starting != table.currentSnapshot().snapshotId()) {
                            try (CloseableIterable<FileScanTask> tasks =
                                         table.newScan().useSnapshot(starting).planFiles()) {
                                tasks.forEach(task -> read.add(task.file().location()));
                            } catch (IOException error) {
                                throw new UncheckedIOException(error);
                            }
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
                    try {
                        delta.commit();
                    } catch (ValidationException conflicting) {
                        /*
                         * What the validations set above report: a commit
                         * made since the statement's snapshot that its change
                         * conflicts with.
                         */
                        throw IcebergFailures.conflict(conflicting.getMessage(), conflicting);
                    }
                });
    }

    /*
     * The common half of every staged change.
     *
     * The staged file's name is derived from (table UUID, base version,
     * operation_id), the base in the one spelling the claim is keyed on, so
     * a retry -- in this process or after a restart, however it spells the
     * base -- arrives at the same name.  Before any work, a file already
     * there is the first attempt's, checked by its summary and returned; a
     * retry that loses the race to write it is answered the same way.  A
     * change already in the base's history is not staged again: the caller
     * committed it and is asking a second time, and the base is the answer.
     *
     * An IllegalArgumentException from Iceberg while the change is made is
     * the change refused by what the table is -- position deletes in a
     * format-version 1 table, say -- and is FAILED_PRECONDITION, with
     * Iceberg's reason.
     */
    private Staged stage(TableAccess access, String expectedTableUuid, String operationId,
                         String fingerprint, Consumer<Table> change) {
        String location = requireMetadataLocation(access);
        requireUuid(expectedTableUuid, "a staged change");
        return withIo(access, location, io -> {
            TableMetadata base = readMetadata(io, location);
            if (!expectedTableUuid.equals(base.uuid())) {
                throw IcebergFailures.uuidMismatch(location);
            }
            String canonical = Locations.canonical(location);
            TableMetadata[] local = new TableMetadata[1];
            ClaimedLocation outcome = claims.run(base.uuid(), operationId, fingerprint,
                    canonical, () -> {
                Snapshot applied = snapshotOf(base, operationId);
                if (applied != null) {
                    requireSamePayload(applied, operationId, fingerprint);
                    local[0] = base;
                    return new ClaimedLocation(location, true);
                }
                StagingTableOperations ops = new StagingTableOperations(base, io,
                        nameUuid("stage", base.uuid() + "\u0000" + canonical, operationId).toString());
                String staged = ops.stagedLocation();
                if (io.newInputFile(staged).exists()) {
                    local[0] = firstAttempt(io, staged, operationId, fingerprint);
                    return new ClaimedLocation(staged, false);
                }
                try {
                    change.accept(new BaseTable(ops, access.name()));
                } catch (AlreadyExistsException lostRace) {
                    local[0] = firstAttempt(io, staged, operationId, fingerprint);
                    return new ClaimedLocation(staged, false);
                } catch (IllegalArgumentException refused) {
                    throw IcebergFailures.refusedByTheTable(location, refused);
                }
                if (ops.staged() == null) {
                    throw new IllegalStateException("the change did not commit to its staging");
                }
                local[0] = ops.staged();
                return new ClaimedLocation(ops.committedLocation(), false);
            }, claimed -> io.newInputFile(claimed.metadataLocation()).exists());
            TableMetadata resolved = local[0] != null
                    ? local[0]
                    : (outcome.alreadyApplied()
                            ? base
                            : readMetadata(io, outcome.metadataLocation()));
            Snapshot snapshot = outcome.alreadyApplied()
                    ? snapshotOf(resolved, operationId)
                    : resolved.currentSnapshot();
            return new Staged(outcome.metadataLocation(), resolved, outcome.alreadyApplied(), snapshot);
        });
    }

    private static TableMetadata firstAttempt(FileIO io, String staged, String operationId, String fingerprint) {
        TableMetadata existing = readMetadata(io, staged);
        Snapshot snapshot = existing.currentSnapshot();
        if (snapshot == null || !operationId.equals(snapshot.summary().get(OPERATION_ID))) {
            throw new IllegalStateException("staged file " + Locations.redact(staged)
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
     * the full scan in memory.  A plan that cannot be made returns the lease
     * whatever stopped it, an Error included.
     */
    public FragmentPlan planFragments(TableAccess access, FilterExpr filter, long splitSize,
                                      int batchSize) {
        String location = requireMetadataLocation(access);
        FileIOCache.Lease lease = fileIos.acquire(access.fileIoProperties());
        try {
            FileIO io = VersionFileIO.of(lease.io(), location);
            TableMetadata metadata = readMetadata(io, location);
            Table table = new BaseTable(new StaticTableOperations(metadata, io), access.name());
            return new FragmentPlan(table, filter, filters, splitSize, batchSize, lease, location);
        } catch (RuntimeException | Error failure) {
            lease.close();
            if (failure instanceof RuntimeException error) {
                throw IcebergFailures.translate(error, location);
            }
            throw failure;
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

    /*
     * Runs action with the request's FileIO, held to the storage of the
     * version at location (VersionFileIO): for a create, the new file's.
     */
    private <T> T withIo(TableAccess access, String location, Function<FileIO, T> action) {
        try (FileIOCache.Lease lease = fileIos.acquire(access.fileIoProperties())) {
            return action.apply(VersionFileIO.of(lease.io(), location));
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

    /*
     * The metadata file a CreateTable names: a *.metadata.json directly in
     * the table's "metadata/", where requireNoTableAt looks for the files of
     * a table already there.  Anywhere else, two tables could share one
     * location without either seeing the other.
     */
    private static String requireInMetadataDirectory(String tableLocation, String metadataLocation) {
        Locations.Place table = Locations.place(tableLocation);
        Locations.Place file = Locations.place(metadataLocation);
        String directory = table.path().replaceAll("/+$", "") + "/metadata/";
        String path = file.path();
        if (file.family() != table.family() || !file.authority().equals(table.authority())
                || !path.startsWith(directory) || path.indexOf('/', directory.length()) >= 0
                || !path.endsWith(".metadata.json") || Locations.hasDotSegment(path)
                || Locations.hasDotSegment(metadataLocation)) {
            throw AgentException.invalidArgument("metadata_location "
                    + Locations.redact(metadataLocation) + " is not a *.metadata.json file directly in"
                    + " the table's metadata directory, " + Locations.redact(tableLocation) + "/metadata/");
        }
        return metadataLocation;
    }

    /*
     * A table location already holding metadata is somebody's table: a
     * *.metadata.json or *.metadata.json.gz directly in its "metadata/".
     * What sits in a subdirectory of it is not looked at, as a purge does
     * not delete it (TablePurge), so that a purged location can be used
     * again; nor is a purge's *.purge marker, which a purge may leave.  The
     * request's own file is not somebody's: a create sent again finds it
     * there.
     */
    private static void requireNoTableAt(FileIO io, String tableLocation, String ownFile) {
        SupportsPrefixOperations listing = (SupportsPrefixOperations) io;
        String own = Locations.canonical(ownFile);
        String directory = Locations.canonical(tableLocation + "/metadata");
        for (FileInfo file : listing.listPrefix(tableLocation + "/metadata/")) {
            String name = file.location();
            if (!name.endsWith(".metadata.json") && !name.endsWith(".metadata.json.gz")) {
                continue;
            }
            String canonical;
            try {
                canonical = Locations.canonical(name);
            } catch (AgentException unusable) {
                continue;   // not a location the agent could read a table from
            }
            if (!canonical.equals(own)
                    && canonical.substring(0, canonical.lastIndexOf('/')).equals(directory)) {
                throw new AlreadyExistsException("table exists at %s", Locations.redact(tableLocation));
            }
        }
    }

    /*
     * The metadata file a request names, read.  A file there that is not
     * Iceberg table metadata -- a field missing or of the wrong type, or a
     * name that is not a metadata file's -- is the request's mistake:
     * INVALID_ARGUMENT, not an internal error.  Text that is not JSON at all
     * is DATA_LOSS, and a failure to read it is storage's (IcebergFailures).
     * A file that is not there is reported as this location's
     * (IcebergFailures.MissingMetadata), so that NOT_FOUND can say whether it
     * was the version the request named.
     */
    static TableMetadata readMetadata(FileIO io, String location) {
        TableMetadataParser.Codec codec;
        try {
            codec = TableMetadataParser.Codec.fromFileName(location);
        } catch (IllegalArgumentException notMetadata) {
            throw AgentException.invalidArgument("\"" + Locations.redact(location)
                    + "\" is not a metadata file; Iceberg names them *.metadata.json");
        }
        InputFile file = io.newInputFile(location);
        JsonNode json;
        try (InputStream raw = file.newStream();
             InputStream in = codec == TableMetadataParser.Codec.GZIP ? new GZIPInputStream(raw) : raw) {
            json = JsonUtil.mapper().readValue(in, JsonNode.class);
        } catch (IOException error) {
            throw new RuntimeIOException(error, "failed to read %s", Locations.redact(location));
        } catch (RuntimeException error) {
            throw IcebergFailures.isNotFound(error)
                    ? new IcebergFailures.MissingMetadata(location, error) : error;
        }
        try {
            return TableMetadataParser.fromJson(file, json);
        } catch (IllegalArgumentException | IllegalStateException invalid) {
            throw new AgentException(AgentException.Code.INVALID_ARGUMENT,
                    BusinessErrorCode.BUSINESS_ERROR_INVALID_ARGUMENT,
                    "the file at " + Locations.redact(location) + " is not Iceberg table metadata: "
                            + invalid.getMessage(), Map.of(), invalid);
        }
    }

    /* Every reported file inside the table's location: a table's files are written under it. */
    private static void requireInside(Table table, List<FileMeta> files) {
        Locations.TableRoot root = Locations.root(table.location());
        for (FileMeta file : files) {
            if (file.getPath().isBlank()) {
                throw AgentException.invalidArgument("a reported file has no path");
            }
            if (!root.contains(file.getPath())) {
                throw AgentException.invalidArgument("\"" + Locations.redact(file.getPath())
                        + "\" is not inside the table's location, " + Locations.redact(table.location()));
            }
        }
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
