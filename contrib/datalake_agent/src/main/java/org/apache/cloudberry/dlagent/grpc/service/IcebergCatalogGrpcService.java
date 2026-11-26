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
package org.apache.cloudberry.dlagent.grpc.service;

import com.google.protobuf.Struct;
import io.grpc.stub.StreamObserver;
import org.apache.cloudberry.dlagent.error.AgentException;
import org.apache.cloudberry.dlagent.iceberg.FileGroups;
import org.apache.cloudberry.dlagent.iceberg.FragmentPlan;
import org.apache.cloudberry.dlagent.iceberg.IcebergTables;
import org.apache.cloudberry.dlagent.iceberg.TableAccess;
import org.apache.cloudberry.dlagent.iceberg.TableViews;
import org.apache.cloudberry.dlagent.mapper.RequestOptionMapper;
import org.apache.cloudberry.dlagent.proto.AppendRequest;
import org.apache.cloudberry.dlagent.proto.AppendResponse;
import org.apache.cloudberry.dlagent.proto.CommitAppendRequest;
import org.apache.cloudberry.dlagent.proto.CommitAppendResponse;
import org.apache.cloudberry.dlagent.proto.CommitFileGroupsRequest;
import org.apache.cloudberry.dlagent.proto.CommitUpdateRequest;
import org.apache.cloudberry.dlagent.proto.CommitUpdateResponse;
import org.apache.cloudberry.dlagent.proto.CreateTableRequest;
import org.apache.cloudberry.dlagent.proto.CreateTableResponse;
import org.apache.cloudberry.dlagent.proto.DropTableRequest;
import org.apache.cloudberry.dlagent.proto.DropTableResponse;
import org.apache.cloudberry.dlagent.proto.FileGroup;
import org.apache.cloudberry.dlagent.proto.FileGroupCommitResult;
import org.apache.cloudberry.dlagent.proto.FragmentBatch;
import org.apache.cloudberry.dlagent.proto.GetFragmentRequest;
import org.apache.cloudberry.dlagent.proto.GetStatisticsRequest;
import org.apache.cloudberry.dlagent.proto.GetStatisticsResponse;
import org.apache.cloudberry.dlagent.proto.IcebergCatalogServiceGrpc;
import org.apache.cloudberry.dlagent.proto.LoadTableRequest;
import org.apache.cloudberry.dlagent.proto.LoadTableResponse;
import org.apache.cloudberry.dlagent.proto.PlanFileGroupsRequest;
import org.apache.cloudberry.dlagent.proto.TableExistsRequest;
import org.apache.cloudberry.dlagent.proto.TableExistsResponse;
import org.apache.cloudberry.dlagent.proto.UpdateRequest;
import org.apache.cloudberry.dlagent.proto.UpdateResponse;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;

import javax.inject.Inject;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * IcebergCatalogService: one RPC per IcebergMetaEngine entry.
 *
 * Every RPC here reaches its table by metadata location (TableRequests): the
 * table lifecycle, statistics, planning, and the staging of appends and
 * updates.  A request that names its table only by name is answered
 * UNIMPLEMENTED until a catalog provider can serve it, and so are the three
 * commits, which only a catalog can make: without one, the caller commits a
 * staged version itself by swapping its own pointer to it.
 *
 * Failures are thrown, not passed to the observer: the exception interceptor
 * turns each into its status and ErrorDetail, with the correlation id.
 */
public final class IcebergCatalogGrpcService
        extends IcebergCatalogServiceGrpc.IcebergCatalogServiceImplBase {
    /* Defaults when the client omits batch_size_hint (GetFragment) or planning options. */
    private static final int DEFAULT_FRAGMENT_BATCH = 256;
    private static final int MAX_FRAGMENT_BATCH = 10_000;
    private static final long DEFAULT_SPLIT_BYTES = 128L * 1024 * 1024;
    private static final long DEFAULT_TARGET_FILE_MB = 512;
    private static final long DEFAULT_MIN_INPUT_FILES = 2;

    private final IcebergTables tables;
    private final TableRequests requests;

    @Inject
    public IcebergCatalogGrpcService(IcebergTables tables, RequestOptionMapper mapper) {
        this.tables = tables;
        this.requests = new TableRequests(mapper);
    }

    @Override
    public void createTable(CreateTableRequest request, StreamObserver<CreateTableResponse> observer) {
        TableAccess access = requests.access(IcebergCatalogServiceGrpc.getCreateTableMethod(),
                request.getTable(), request.getHeadersList(), request.getStorage(), "", true,
                request.getLocation());
        org.apache.iceberg.Schema schema = TableViews.schema(request.getSchema());
        PartitionSpec spec = TableViews.partitionSpec(schema, request.getPartitionSpec());
        SortOrder order = TableViews.sortOrder(schema, request.getSortOrder());
        IcebergTables.Created created = tables.create(access, schema, spec, order,
                request.getTablePropertiesMap(), request.getOperationId());
        TableMetadata metadata = created.metadata();
        CreateTableResponse.Builder response = CreateTableResponse.newBuilder()
                .setTable(request.getTable())
                .setSchema(TableViews.schema(metadata.schema()))
                .setTableMetadata(TableViews.metadata(access.name(), created.metadataLocation(), metadata))
                .setMetadataLocation(created.metadataLocation());
        if (metadata.uuid() != null) {
            response.setTableUuid(metadata.uuid());
        }
        if (metadata.currentSnapshot() != null) {
            response.setSnapshotId(metadata.currentSnapshot().snapshotId());
        }
        reply(observer, response.build());
    }

    @Override
    public void loadTable(LoadTableRequest request, StreamObserver<LoadTableResponse> observer) {
        TableAccess access = requests.access(IcebergCatalogServiceGrpc.getLoadTableMethod(),
                request.getTable(), request.getHeadersList(), request.getStorage(), "", false, "");
        reply(observer, tables.read(access, table -> {
            TableMetadata metadata = TableViews.metadata(table);
            Snapshot current = metadata.currentSnapshot();
            LoadTableResponse.Builder response = LoadTableResponse.newBuilder()
                    .setTable(request.getTable())
                    .setTableMetadata(TableViews.metadata(access.name(), access.metadataLocation(), metadata))
                    .setMetadataLocation(access.metadataLocation());
            // A format v1 table may have no UUID: its table_uuid is left empty.
            if (metadata.uuid() != null) {
                response.setTableUuid(metadata.uuid());
            }
            if (current != null) {
                response.setSnapshotId(current.snapshotId()).setSequenceNumber(current.sequenceNumber());
            }
            return response.build();
        }));
    }

    @Override
    public void tableExists(TableExistsRequest request, StreamObserver<TableExistsResponse> observer) {
        TableAccess access = requests.access(IcebergCatalogServiceGrpc.getTableExistsMethod(),
                request.getTable(), request.getHeadersList(), request.getStorage(), "", false, "");
        reply(observer, TableExistsResponse.newBuilder()
                .setExists(tables.exists(access))
                .build());
    }

    @Override
    public void dropTable(DropTableRequest request, StreamObserver<DropTableResponse> observer) {
        TableAccess access = requests.access(IcebergCatalogServiceGrpc.getDropTableMethod(),
                request.getTable(), request.getHeadersList(), request.getStorage(), "", false, "");
        tables.drop(access, request.getPurge(), request.getExpectedTableUuid());
        reply(observer, DropTableResponse.newBuilder().setDropped(true).build());
    }

    @Override
    public void getStatistics(GetStatisticsRequest request,
                              StreamObserver<GetStatisticsResponse> observer) {
        TableAccess access = requests.access(IcebergCatalogServiceGrpc.getGetStatisticsMethod(),
                request.getTable(), request.getHeadersList(), request.getStorage(), "", false, "");
        reply(observer, tables.read(access, table -> {
            Snapshot snapshot = request.hasSnapshotId()
                    ? IcebergTables.requireSnapshot(table, request.getSnapshotId())
                    : table.currentSnapshot();
            GetStatisticsResponse.Builder response = GetStatisticsResponse.newBuilder()
                    .setStatistics(TableViews.statistics(snapshot));
            if (snapshot != null) {
                response.setSnapshotId(snapshot.snapshotId()).setSequenceNumber(snapshot.sequenceNumber());
            }
            return response.build();
        }));
    }

    /*
     * Append and Update stage: the response's staging_id is the staged
     * metadata file, for the caller to make current.  outcome and
     * committed_metadata_location stay unset; only a commit can report them
     * (proto/README.md, "Known limits").
     */
    @Override
    public void append(AppendRequest request, StreamObserver<AppendResponse> observer) {
        TableAccess access = requests.access(IcebergCatalogServiceGrpc.getAppendMethod(),
                request.getTable(), request.getHeadersList(), request.getStorage(), "", false, "");
        IcebergTables.Staged staged = tables.stageAppend(access, new IcebergTables.WriteChange(
                request.getDataFilesList(),
                request.hasStartingSnapshotId() ? request.getStartingSnapshotId() : null,
                request.getExpectedTableUuid(), request.getOperationId(), request.getAuditContext(),
                options(request.getWriteOptions(), Set.of(), "write_options")));
        reply(observer, AppendResponse.newBuilder()
                .setStagingId(staged.metadataLocation())
                .setTableMetadata(TableViews.staged(access, staged))
                .setOperationId(request.getOperationId())
                .build());
    }

    @Override
    public void update(UpdateRequest request, StreamObserver<UpdateResponse> observer) {
        TableAccess access = requests.access(IcebergCatalogServiceGrpc.getUpdateMethod(),
                request.getTable(), request.getHeadersList(), request.getStorage(), "", false, "");
        IcebergTables.Staged staged = tables.stageUpdate(access, new IcebergTables.WriteChange(
                request.getDataFilesList(),
                request.hasStartingSnapshotId() ? request.getStartingSnapshotId() : null,
                request.getExpectedTableUuid(), request.getOperationId(), request.getAuditContext(),
                options(request.getWriteOptions(), Set.of(), "write_options")));
        reply(observer, UpdateResponse.newBuilder()
                .setStagingId(staged.metadataLocation())
                .setTableMetadata(TableViews.staged(access, staged))
                .setOperationId(request.getOperationId())
                .build());
    }

    @Override
    public void commitAppend(CommitAppendRequest request,
                             StreamObserver<CommitAppendResponse> observer) {
        throw TableRequests.needsCommitCatalog(IcebergCatalogServiceGrpc.getCommitAppendMethod());
    }

    @Override
    public void commitUpdate(CommitUpdateRequest request,
                             StreamObserver<CommitUpdateResponse> observer) {
        throw TableRequests.needsCommitCatalog(IcebergCatalogServiceGrpc.getCommitUpdateMethod());
    }

    @Override
    public void getFragment(GetFragmentRequest request, StreamObserver<FragmentBatch> observer) {
        TableAccess access = requests.access(IcebergCatalogServiceGrpc.getGetFragmentMethod(),
                request.getTable(), request.getHeadersList(), request.getStorage(),
                request.getMetadataLocation(), false, "");
        Map<String, String> scan = options(request.getScanOptions(), Set.of("split_size"), "scan_options");
        long splitSize = positive(scan, "split_size", DEFAULT_SPLIT_BYTES);
        long hint = Integer.toUnsignedLong(request.getBatchSizeHint());
        int batch = hint == 0 ? DEFAULT_FRAGMENT_BATCH : (int) Math.min(hint, MAX_FRAGMENT_BATCH);
        FragmentPlan plan = tables.planFragments(access,
                request.hasFilter() ? request.getFilter() : null, splitSize, batch);
        StreamSender.send(observer, plan, plan);
    }

    @Override
    public void planFileGroups(PlanFileGroupsRequest request, StreamObserver<FileGroup> observer) {
        TableAccess access = requests.access(IcebergCatalogServiceGrpc.getPlanFileGroupsMethod(),
                request.getTable(), request.getHeadersList(), request.getStorage(), "", false, "");
        Map<String, String> plan = options(request.getPlanOptions(),
                Set.of("target_file_size_mb", "min_input_files"), "plan_options");
        long targetMb = positive(plan, "target_file_size_mb", DEFAULT_TARGET_FILE_MB);
        long targetBytes;
        try {
            targetBytes = Math.multiplyExact(targetMb, 1024L * 1024L);
        } catch (ArithmeticException overflow) {
            throw AgentException.invalidArgument("option \"target_file_size_mb\" is too large: " + targetMb);
        }
        long minFiles = Math.min(positive(plan, "min_input_files", DEFAULT_MIN_INPUT_FILES),
                Integer.MAX_VALUE);
        List<FileGroups.Group> groups = tables.planFileGroups(access,
                request.hasStartingSnapshotId() ? request.getStartingSnapshotId() : null,
                targetBytes, (int) minFiles);
        StreamSender.send(observer, mapped(groups.iterator(), TableViews::fileGroup), () -> { });
    }

    @Override
    public StreamObserver<CommitFileGroupsRequest> commitFileGroups(
            StreamObserver<FileGroupCommitResult> observer) {
        return Unimplemented.answerStream(observer,
                TableRequests.needsCommitCatalog(IcebergCatalogServiceGrpc.getCommitFileGroupsMethod()));
    }

    private static <T> void reply(StreamObserver<T> observer, T response) {
        observer.onNext(response);
        observer.onCompleted();
    }

    private static <A, B> Iterator<B> mapped(Iterator<A> source, Function<A, B> map) {
        return new Iterator<>() {
            @Override
            public boolean hasNext() {
                return source.hasNext();
            }

            @Override
            public B next() {
                return map.apply(source.next());
            }
        };
    }

    /*
     * The options a request carries in a Struct.  A name the RPC does not
     * take is refused: a misspelt option would otherwise be silently ignored.
     */
    private static Map<String, String> options(Struct struct, Set<String> allowed, String field) {
        Map<String, String> options = RequestOptionMapper.options(struct);
        for (String key : options.keySet()) {
            if (!allowed.contains(key)) {
                throw AgentException.invalidArgument(field + " has no option \"" + key + "\""
                        + (allowed.isEmpty() ? "; it takes none" : "; it takes " + allowed));
            }
        }
        return options;
    }

    private static long positive(Map<String, String> options, String key, long fallback) {
        String value = options.get(key);
        if (value == null) {
            return fallback;
        }
        try {
            long parsed = Long.parseLong(value);
            if (parsed > 0) {
                return parsed;
            }
        } catch (NumberFormatException ignored) {
            // Refused below, with the option's name.
        }
        throw AgentException.invalidArgument("option \"" + key + "\" must be a positive integer");
    }
}
