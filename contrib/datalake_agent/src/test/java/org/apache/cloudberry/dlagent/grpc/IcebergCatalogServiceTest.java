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
package org.apache.cloudberry.dlagent.grpc;

import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import org.apache.cloudberry.dlagent.grpc.service.IcebergCatalogGrpcService;
import org.apache.cloudberry.dlagent.iceberg.FileIOCache;
import org.apache.cloudberry.dlagent.iceberg.IcebergTables;
import org.apache.cloudberry.dlagent.iceberg.OperationClaims;
import org.apache.cloudberry.dlagent.iceberg.TableViewKeys;
import org.apache.cloudberry.dlagent.mapper.RequestOptionMapper;
import org.apache.cloudberry.dlagent.proto.AppendRequest;
import org.apache.cloudberry.dlagent.proto.AppendResponse;
import org.apache.cloudberry.dlagent.proto.AuditContext;
import org.apache.cloudberry.dlagent.proto.BusinessErrorCode;
import org.apache.cloudberry.dlagent.proto.CommitAppendRequest;
import org.apache.cloudberry.dlagent.proto.CreateTableRequest;
import org.apache.cloudberry.dlagent.proto.CreateTableResponse;
import org.apache.cloudberry.dlagent.proto.DropTableRequest;
import org.apache.cloudberry.dlagent.proto.ErrorDetail;
import org.apache.cloudberry.dlagent.proto.FileGroup;
import org.apache.cloudberry.dlagent.proto.FileMeta;
import org.apache.cloudberry.dlagent.proto.FragmentBatch;
import org.apache.cloudberry.dlagent.proto.GetFragmentRequest;
import org.apache.cloudberry.dlagent.proto.GetStatisticsRequest;
import org.apache.cloudberry.dlagent.proto.GetStatisticsResponse;
import org.apache.cloudberry.dlagent.proto.Header;
import org.apache.cloudberry.dlagent.proto.IcebergCatalogServiceGrpc;
import org.apache.cloudberry.dlagent.proto.LoadTableRequest;
import org.apache.cloudberry.dlagent.proto.LoadTableResponse;
import org.apache.cloudberry.dlagent.proto.PlanFileGroupsRequest;
import org.apache.cloudberry.dlagent.proto.Schema;
import org.apache.cloudberry.dlagent.proto.StorageConfig;
import org.apache.cloudberry.dlagent.proto.TableExistsRequest;
import org.apache.cloudberry.dlagent.proto.TableIdentifier;
import org.apache.cloudberry.dlagent.proto.UpdateRequest;
import org.apache.cloudberry.dlagent.proto.UpdateResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Each IcebergCatalogService RPC in-process, through the interceptor chain
 * the agent mounts, against tables on the local file system.
 */
class IcebergCatalogServiceTest {
    private static final VersionInfo VERSIONS = new VersionInfo("1.0.0", "1.0.0");
    private static final TableIdentifier TABLE = TableIdentifier.newBuilder()
            .setPrefix("cat").addNamespace("ns").setName("t").build();
    private static final Schema SCHEMA = Schema.newBuilder().setJson("{\"type\":\"struct\","
            + "\"schema-id\":0,\"fields\":[{\"id\":1,\"name\":\"id\",\"required\":true,"
            + "\"type\":\"long\"}]}").build();

    @TempDir
    Path dir;

    private FileIOCache ios;
    private Server server;
    private ManagedChannel channel;
    private IcebergCatalogServiceGrpc.IcebergCatalogServiceBlockingStub stub;
    private String tableLocation;

    @BeforeEach
    void start() throws Exception {
        ios = new FileIOCache();
        IcebergCatalogGrpcService service = new IcebergCatalogGrpcService(
                new IcebergTables(ios, new OperationClaims()), new RequestOptionMapper());
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name)
                .addService(ServerInterceptors.intercept(service, AgentServer.businessChain(VERSIONS, null, () -> true)))
                .build().start();
        channel = InProcessChannelBuilder.forName(name).build();
        Channel client = Calls.withClientVersion(channel, "1.0.0");
        stub = IcebergCatalogServiceGrpc.newBlockingStub(client);
        tableLocation = dir.toUri() + "t";
    }

    @AfterEach
    void stop() {
        channel.shutdownNow();
        server.shutdownNow();
        ios.close();
    }

    private static Value str(String value) {
        return Value.newBuilder().setStringValue(value).build();
    }

    private static Header header(String key, String value) {
        return Header.newBuilder().setKey(key).addValues(value).build();
    }

    private static Header at(String metadataLocation) {
        return header("metadata_location", metadataLocation);
    }

    private CreateTableResponse create() {
        return stub.createTable(CreateTableRequest.newBuilder().setTable(TABLE)
                .setLocation(tableLocation)
                .setSchema(SCHEMA).setOperationId("create").build());
    }

    private static FileMeta data(String path, long size) {
        return FileMeta.newBuilder().setPath(path).setFormat(org.apache.cloudberry.dlagent.proto.FileFormat.FILE_FORMAT_PARQUET)
                .setContent(org.apache.cloudberry.dlagent.proto.FileContent.FILE_CONTENT_DATA).setFileSize(size)
                .setRecordCount(size / 10).build();
    }

    private static ErrorDetail detail(StatusRuntimeException e) {
        return Calls.detailOf(e);
    }

    @Test
    void lifecycleByMetadataLocation() {
        CreateTableResponse created = create();
        assertTrue(created.getMetadataLocation().startsWith(tableLocation + "/metadata/"));
        assertFalse(created.getTableUuid().isEmpty());
        assertEquals("1.0.0", created.getResponseHeader().getServerVersion());
        assertTrue(created.getSchema().getJson().contains("\"name\":\"id\""),
                created.getSchema().getJson());
        assertFalse(created.hasSnapshotId());

        LoadTableResponse loaded = stub.loadTable(LoadTableRequest.newBuilder().setTable(TABLE)
                .addHeaders(at(created.getMetadataLocation())).build());
        assertEquals(created.getTableUuid(), loaded.getTableUuid());
        assertEquals(created.getMetadataLocation(), loaded.getMetadataLocation());
        assertFalse(loaded.hasSnapshotId());
        assertFalse(loaded.hasSequenceNumber());
        assertEquals("cat.ns.t", loaded.getTableMetadata().getFieldsOrThrow(TableViewKeys.Metadata.NAME).getStringValue());

        assertTrue(stub.tableExists(TableExistsRequest.newBuilder().setTable(TABLE)
                .addHeaders(at(created.getMetadataLocation())).build()).getExists());

        GetStatisticsResponse empty = stub.getStatistics(GetStatisticsRequest.newBuilder().setTable(TABLE)
                .addHeaders(at(created.getMetadataLocation())).build());
        assertFalse(empty.hasSnapshotId());

        AppendRequest append = AppendRequest.newBuilder().setTable(TABLE)
                .addHeaders(at(created.getMetadataLocation()))
                .addDataFiles(data(tableLocation + "/data/a.parquet", 1000))
                .setOperationId("insert-1").setExpectedTableUuid(created.getTableUuid()).build();
        AppendResponse staged = stub.append(append);
        assertNotEquals(created.getMetadataLocation(), staged.getStagingId());
        assertEquals("insert-1", staged.getOperationId());
        assertEquals("", staged.getCommittedMetadataLocation(), "staging commits nothing");
        assertEquals(staged.getStagingId(), stub.append(append).getStagingId(), "a retry is the same staging");

        GetStatisticsResponse stats = stub.getStatistics(GetStatisticsRequest.newBuilder().setTable(TABLE)
                .addHeaders(at(staged.getStagingId())).build());
        assertEquals("100", stats.getStatistics().getFieldsOrThrow(TableViewKeys.Statistics.RECORD_COUNT).getStringValue());
        assertTrue(stats.hasSnapshotId());
        assertEquals(1, stats.getSequenceNumber());

        UpdateResponse updated = stub.update(UpdateRequest.newBuilder().setTable(TABLE)
                .addHeaders(at(staged.getStagingId()))
                .addDataFiles(FileMeta.newBuilder().setPath(tableLocation + "/data/d.parquet")
                        .setFormat(org.apache.cloudberry.dlagent.proto.FileFormat.FILE_FORMAT_PARQUET)
                        .setFileSize(10).setRecordCount(1)
                        .setContent(org.apache.cloudberry.dlagent.proto.FileContent.FILE_CONTENT_POSITION_DELETES))
                .setStartingSnapshotId(stats.getSnapshotId())
                .setOperationId("delete-1").setExpectedTableUuid(created.getTableUuid()).build());

        List<FragmentBatch> batches = new ArrayList<>();
        stub.getFragment(GetFragmentRequest.newBuilder().setTable(TABLE)
                .setMetadataLocation(updated.getStagingId()).setBatchSizeHint(2)
                .setScanOptions(Struct.newBuilder().putFields("split_size", str("250"))).build())
                .forEachRemaining(batches::add);
        assertEquals(2, batches.size(), "four splits of a, two per batch");
        for (FragmentBatch batch : batches) {
            assertEquals("1.0.0", batch.getResponseHeader().getServerVersion());
            assertEquals(1, batch.getDeletePoolCount());
        }

        PlanFileGroupsRequest plan = PlanFileGroupsRequest.newBuilder().setTable(TABLE)
                .addHeaders(at(updated.getStagingId()))
                .setPlanOptions(Struct.newBuilder().putFields("min_input_files", str("1"))).build();
        List<FileGroup> groups = new ArrayList<>();
        stub.planFileGroups(plan).forEachRemaining(groups::add);
        assertEquals(1, groups.size());
        assertEquals(1, groups.get(0).getDeleteFilesCount());
        // Planned against "current": the group says which snapshot that was.
        LoadTableResponse head = stub.loadTable(LoadTableRequest.newBuilder().setTable(TABLE)
                .addHeaders(at(updated.getStagingId())).build());
        assertEquals(head.getSnapshotId(), groups.get(0).getPlannedSnapshotId());

        stub.dropTable(DropTableRequest.newBuilder().setTable(TABLE).addHeaders(at(updated.getStagingId()))
                .setPurge(true).setExpectedTableUuid(created.getTableUuid()).build());
        assertFalse(stub.tableExists(TableExistsRequest.newBuilder().setTable(TABLE)
                .addHeaders(at(updated.getStagingId())).build()).getExists());
        assertEquals(0, ios.activeLeases());
    }

    /*
     * Format v1 does not require a table-uuid, and a table written without
     * one has none.  LoadTable answers it with table_uuid empty.
     */
    @Test
    void aVersionOneTableWithoutAUuidLoads() throws Exception {
        Path metadata = dir.resolve("v1/metadata/00000-v1.metadata.json");
        Files.createDirectories(metadata.getParent());
        Files.writeString(metadata, "{\"format-version\":1,\"location\":\"" + dir.toUri() + "v1\","
                + "\"last-updated-ms\":1700000000000,\"last-column-id\":1,"
                + "\"schema\":{\"type\":\"struct\",\"fields\":[{\"id\":1,\"name\":\"id\","
                + "\"required\":true,\"type\":\"long\"}]},\"partition-spec\":[],\"properties\":{}}");

        LoadTableResponse loaded = stub.loadTable(LoadTableRequest.newBuilder().setTable(TABLE)
                .addHeaders(at(metadata.toUri().toString())).build());
        assertEquals("", loaded.getTableUuid());
        assertEquals("", loaded.getTableMetadata().getFieldsOrThrow(TableViewKeys.Metadata.TABLE_UUID)
                .getStringValue());
        assertEquals(1, loaded.getTableMetadata().getFieldsOrThrow(TableViewKeys.Metadata.FORMAT_VERSION)
                .getNumberValue());
        assertEquals(metadata.toUri().toString(), loaded.getMetadataLocation());
        assertFalse(loaded.hasSnapshotId());
    }

    @Test
    void credentialsGoInStorageConfigOnly() {
        CreateTableResponse created = create();
        StatusRuntimeException inHeader = assertThrows(StatusRuntimeException.class, () -> stub.loadTable(
                LoadTableRequest.newBuilder().setTable(TABLE).addHeaders(at(created.getMetadataLocation()))
                        .addHeaders(header("secret_access_key", "SECRETFAKE")).build()));
        assertEquals(Status.Code.INVALID_ARGUMENT, inHeader.getStatus().getCode());
        assertFalse(detail(inHeader).getRetryable(), "the request's fault: sending it again cannot help");
        assertFalse(inHeader.getStatus().getDescription().contains("SECRETFAKE"));
        assertTrue(stub.tableExists(TableExistsRequest.newBuilder().setTable(TABLE)
                .addHeaders(at(created.getMetadataLocation()))
                .setStorage(StorageConfig.newBuilder().putCredentials("secret_access_key", "SECRETFAKE")
                        .putCredentials("access_key_id", "AKIAFAKE"))
                .build()).getExists());
    }

    @Test
    void failuresCarryTheirBusinessCode() {
        CreateTableResponse created = create();
        StatusRuntimeException missing = assertThrows(StatusRuntimeException.class, () -> stub.loadTable(
                LoadTableRequest.newBuilder().setTable(TABLE)
                        .addHeaders(at(tableLocation + "/metadata/00009-gone.metadata.json")).build()));
        assertEquals(Status.Code.NOT_FOUND, missing.getStatus().getCode());
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_NOT_FOUND, detail(missing).getBusinessCode());
        assertFalse(detail(missing).getCorrelationId().isEmpty());

        assertEquals(created.getMetadataLocation(), create().getMetadataLocation(),
                "the same operation_id is the same create");
        StatusRuntimeException exists = assertThrows(StatusRuntimeException.class, () -> stub.createTable(
                CreateTableRequest.newBuilder().setTable(TABLE).addHeaders(header("table_location", tableLocation))
                        .setOperationId("another").build()));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_ALREADY_EXISTS, detail(exists).getBusinessCode());

        StatusRuntimeException wrongUuid = assertThrows(StatusRuntimeException.class, () -> stub.dropTable(
                DropTableRequest.newBuilder().setTable(TABLE).addHeaders(at(created.getMetadataLocation()))
                        .setExpectedTableUuid("not-it").build()));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_CONFLICT, detail(wrongUuid).getBusinessCode());

        StatusRuntimeException unknownOption = assertThrows(StatusRuntimeException.class, () -> stub.loadTable(
                LoadTableRequest.newBuilder().setTable(TABLE).addHeaders(at(created.getMetadataLocation()))
                        .addHeaders(header("secretkey", "x")).build()));
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_INVALID_ARGUMENT, detail(unknownOption).getBusinessCode());

        StatusRuntimeException badScan = assertThrows(StatusRuntimeException.class, () ->
                stub.getFragment(GetFragmentRequest.newBuilder().setTable(TABLE)
                        .setMetadataLocation(created.getMetadataLocation())
                        .setScanOptions(Struct.newBuilder().putFields("snapshot", str("1"))).build()).hasNext());
        assertEquals(Status.Code.INVALID_ARGUMENT, badScan.getStatus().getCode());
        assertEquals(0, ios.activeLeases());
    }

    @Test
    void whatNeedsACatalogIsUnimplemented() {
        CreateTableResponse created = create();
        StatusRuntimeException byName = assertThrows(StatusRuntimeException.class, () -> stub.loadTable(
                LoadTableRequest.newBuilder().setTable(TABLE).build()));
        assertEquals(Status.Code.UNIMPLEMENTED, byName.getStatus().getCode());
        assertTrue(byName.getStatus().getDescription().contains("IcebergCatalogService/LoadTable"));
        assertTrue(byName.getStatus().getDescription().contains("catalog"));

        StatusRuntimeException polaris = assertThrows(StatusRuntimeException.class, () -> stub.tableExists(
                TableExistsRequest.newBuilder().setTable(TABLE).addHeaders(header("type", "polaris")).build()));
        assertTrue(polaris.getStatus().getDescription().contains("\"rest\" catalogs"),
                polaris.getStatus().getDescription());

        StatusRuntimeException commit = assertThrows(StatusRuntimeException.class, () -> stub.commitAppend(
                CommitAppendRequest.newBuilder().setTable(TABLE).addHeaders(at(created.getMetadataLocation()))
                        .build()));
        assertEquals(Status.Code.UNIMPLEMENTED, commit.getStatus().getCode());
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_UNSPECIFIED, detail(commit).getBusinessCode());
    }

    /*
     * A client that stops reading cancels the stream; the plan behind it --
     * manifest readers and the FileIO lease -- is released.
     */
    @Test
    void cancelledFragmentStreamReleasesItsPlan() throws Exception {
        CreateTableResponse created = create();
        AppendRequest.Builder append = AppendRequest.newBuilder().setTable(TABLE)
                .addHeaders(at(created.getMetadataLocation())).setOperationId("many")
                .setExpectedTableUuid(created.getTableUuid());
        for (int i = 0; i < 200; i++) {
            append.addDataFiles(data(tableLocation + "/data/f" + i + ".parquet", 100));
        }
        String head = stub.append(append.build()).getStagingId();

        CompletableFuture<Status> closed = new CompletableFuture<>();
        IcebergCatalogServiceGrpc.newStub(Calls.withClientVersion(channel, "1.0.0")).getFragment(
                GetFragmentRequest.newBuilder().setTable(TABLE).setMetadataLocation(head).setBatchSizeHint(1)
                        .build(),
                new ClientResponseObserver<GetFragmentRequest, FragmentBatch>() {
                    private ClientCallStreamObserver<GetFragmentRequest> call;

                    @Override
                    public void beforeStart(ClientCallStreamObserver<GetFragmentRequest> requestStream) {
                        call = requestStream;
                        requestStream.disableAutoRequestWithInitial(1);
                    }

                    @Override
                    public void onNext(FragmentBatch value) {
                        call.cancel("enough", null);
                    }

                    @Override
                    public void onError(Throwable t) {
                        closed.complete(Status.fromThrowable(t));
                    }

                    @Override
                    public void onCompleted() {
                        closed.complete(Status.OK);
                    }
                });
        assertEquals(Status.Code.CANCELLED, closed.get(10, TimeUnit.SECONDS).getCode());
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (ios.activeLeases() != 0 && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertEquals(0, ios.activeLeases());

        // Read to the end, it is all there.
        int fragments = 0;
        for (Iterator<FragmentBatch> it = stub.getFragment(GetFragmentRequest.newBuilder().setTable(TABLE)
                .setMetadataLocation(head).setBatchSizeHint(7).build()); it.hasNext(); ) {
            fragments += it.next().getFragmentsCount();
        }
        assertEquals(200, fragments);
        assertEquals(0, ios.activeLeases());
    }

    @Test
    void unsignedBatchHintAndInvalidInputsAreHandledCleanly() {
        CreateTableResponse created = create();
        String head = stub.append(AppendRequest.newBuilder().setTable(TABLE)
                .addHeaders(at(created.getMetadataLocation()))
                .addDataFiles(data(tableLocation + "/data/u.parquet", 100))
                .setOperationId("unsigned-hint")
                .setExpectedTableUuid(created.getTableUuid()).build()).getStagingId();

        // uint32 4294967295 is -1 in signed Java int; must clamp instead of looping forever.
        List<FragmentBatch> batches = new ArrayList<>();
        stub.getFragment(GetFragmentRequest.newBuilder().setTable(TABLE)
                .setMetadataLocation(head).setBatchSizeHint(-1).build())
                .forEachRemaining(batches::add);
        assertEquals(1, batches.size());
        assertEquals(1, batches.get(0).getFragmentsCount());

        // Overflowing target_file_size_mb must be INVALID_ARGUMENT, not INTERNAL.
        StatusRuntimeException overflow = assertThrows(StatusRuntimeException.class, () ->
                stub.planFileGroups(PlanFileGroupsRequest.newBuilder().setTable(TABLE)
                        .addHeaders(at(head))
                        .setPlanOptions(Struct.newBuilder()
                                .putFields("target_file_size_mb", str("9000000000000")))
                        .build()).hasNext());
        assertEquals(Status.Code.INVALID_ARGUMENT, overflow.getStatus().getCode());

        // Malformed S3 URI must be INVALID_ARGUMENT, not CONFLICT.
        StatusRuntimeException badS3 = assertThrows(StatusRuntimeException.class, () ->
                stub.loadTable(LoadTableRequest.newBuilder().setTable(TABLE)
                        .addHeaders(at("s3:/bucket/t/metadata/00000-x.metadata.json")).build()));
        assertEquals(Status.Code.INVALID_ARGUMENT, badS3.getStatus().getCode());

        // CreateTable with different payload under same operation_id must fail.
        Schema otherSchema = Schema.newBuilder().setJson("{\"type\":\"struct\","
                + "\"schema-id\":0,\"fields\":[{\"id\":1,\"name\":\"other\",\"required\":true,"
                + "\"type\":\"string\"}]}").build();
        StatusRuntimeException mismatch = assertThrows(StatusRuntimeException.class, () ->
                stub.createTable(CreateTableRequest.newBuilder().setTable(TABLE)
                        .setLocation(tableLocation).setSchema(otherSchema)
                        .setOperationId("create").build()));
        assertEquals(Status.Code.INVALID_ARGUMENT, mismatch.getStatus().getCode());

        // Non-v2 format-version must be refused.
        StatusRuntimeException badVersion = assertThrows(StatusRuntimeException.class, () ->
                stub.createTable(CreateTableRequest.newBuilder().setTable(TABLE)
                        .setLocation(tableLocation + "-v3").setSchema(SCHEMA)
                        .putTableProperties("format-version", "3").build()));
        assertEquals(Status.Code.INVALID_ARGUMENT, badVersion.getStatus().getCode());
    }

    /*
     * An S3 location with a '?' or a '#' names another object than its
     * spelling -- S3 reads the key only up to either -- so a request that
     * carries one, wherever, is refused as it arrives, before any storage is
     * reached.
     */
    @Test
    void anS3LocationWithAQueryOrFragmentIsRefusedAsTheRequestArrives() {
        String metadata = "s3://bucket/t/metadata/00000-x.metadata.json";
        List<Runnable> requests = List.of(
                () -> stub.loadTable(LoadTableRequest.newBuilder().setTable(TABLE)
                        .addHeaders(at(metadata + "?x")).build()),
                () -> stub.tableExists(TableExistsRequest.newBuilder().setTable(TABLE)
                        .addHeaders(at(metadata + "#x")).build()),
                () -> stub.getFragment(GetFragmentRequest.newBuilder().setTable(TABLE)
                        .setMetadataLocation(metadata + "?x").build()).hasNext(),
                () -> stub.createTable(CreateTableRequest.newBuilder().setTable(TABLE)
                        .addHeaders(at(metadata + "?x")).setSchema(SCHEMA).setOperationId("c").build()),
                () -> stub.createTable(CreateTableRequest.newBuilder().setTable(TABLE)
                        .setLocation("s3a://bucket/t?x").setSchema(SCHEMA).setOperationId("c").build()));
        for (Runnable request : requests) {
            StatusRuntimeException refused = assertThrows(StatusRuntimeException.class, request::run);
            assertEquals(Status.Code.INVALID_ARGUMENT, refused.getStatus().getCode(), refused.toString());
            assertTrue(detail(refused).getMessage().contains("'?' or a '#'"), detail(refused).getMessage());
        }
    }

    /*
     * Who created a table is not one of its properties: those go on into
     * every later version, where LoadTable and other engines would show the
     * creating statement as every version's.  A staged change records its
     * own statement, in its snapshot's summary.
     */
    @Test
    void theCreatorIsNotATableProperty() {
        AuditContext audit = AuditContext.newBuilder().setQueryId("q-create").setXid("7")
                .setSessionId("s-1").setUserId("alice").build();
        CreateTableResponse created = stub.createTable(CreateTableRequest.newBuilder().setTable(TABLE)
                .setLocation(tableLocation).setSchema(SCHEMA).setOperationId("create")
                .setAuditContext(audit).build());
        AppendResponse staged = stub.append(AppendRequest.newBuilder().setTable(TABLE)
                .addHeaders(at(created.getMetadataLocation()))
                .addDataFiles(data(tableLocation + "/data/a.parquet", 100))
                .setOperationId("insert-1").setExpectedTableUuid(created.getTableUuid())
                .setAuditContext(audit.toBuilder().setQueryId("q-insert")).build());

        Struct properties = stub.loadTable(LoadTableRequest.newBuilder().setTable(TABLE)
                .addHeaders(at(staged.getStagingId())).build()).getTableMetadata()
                .getFieldsOrThrow(TableViewKeys.Metadata.PROPERTIES).getStructValue();
        for (String key : List.of("cloudberry.query-id", "cloudberry.xid", "cloudberry.session",
                "cloudberry.user")) {
            assertFalse(properties.containsFields(key), key + " in " + properties);
        }
        assertEquals("merge-on-read", properties.getFieldsOrThrow("write.delete.mode").getStringValue());
        Struct summary = staged.getTableMetadata().getFieldsOrThrow(TableViewKeys.Metadata.SNAPSHOT_SUMMARY)
                .getStructValue();
        assertEquals("q-insert", summary.getFieldsOrThrow("cloudberry.query-id").getStringValue());
        assertEquals("alice", summary.getFieldsOrThrow("cloudberry.user").getStringValue());
    }
}
