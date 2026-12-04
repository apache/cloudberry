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

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.apache.cloudberry.dlagent.grpc.service.IcebergCatalogGrpcService;
import org.apache.cloudberry.dlagent.iceberg.FileIOCache;
import org.apache.cloudberry.dlagent.iceberg.IcebergTables;
import org.apache.cloudberry.dlagent.iceberg.OperationClaims;
import org.apache.cloudberry.dlagent.mapper.RequestOptionMapper;
import org.apache.cloudberry.dlagent.proto.AppendRequest;
import org.apache.cloudberry.dlagent.proto.CreateTableRequest;
import org.apache.cloudberry.dlagent.proto.CreateTableResponse;
import org.apache.cloudberry.dlagent.proto.FileMeta;
import org.apache.cloudberry.dlagent.proto.FilterExpr;
import org.apache.cloudberry.dlagent.proto.FragmentBatch;
import org.apache.cloudberry.dlagent.proto.GetFragmentRequest;
import org.apache.cloudberry.dlagent.proto.Header;
import org.apache.cloudberry.dlagent.proto.IcebergCatalogServiceGrpc;
import org.apache.cloudberry.dlagent.proto.TableIdentifier;
import org.apache.cloudberry.dlagent.proto.UpdateRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;

import java.lang.management.ManagementFactory;
import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The agent's heap across many plans: what one GetFragment holds -- manifest
 * readers, a FileIO lease, the batches in flight -- has to be gone when it
 * ends, or a long-lived agent grows with every query.
 *
 * Opt-in, since it takes a while: DATALAKE_TEST_PLAN_CALLS is the number of
 * plans.  Against MinIO when DATALAKE_TEST_S3_* names one, otherwise against
 * the local file system.  It prints the heap after a full GC at each tenth
 * of the run, and fails if the last is more than 16 MB above the first,
 * which is measured after a warm-up tenth.
 */
class PlanMemoryTest {
    private static final long ALLOWED_GROWTH = 16L * 1024 * 1024;
    private static final TableIdentifier TABLE = TableIdentifier.newBuilder()
            .setPrefix("cat").addNamespace("ns").setName("mem").build();

    @TempDir
    Path dir;

    private static long heapAfterGc() throws InterruptedException {
        for (int i = 0; i < 3; i++) {
            System.gc();
            Thread.sleep(50);
        }
        return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
    }

    private static com.google.protobuf.Value str(String value) {
        return com.google.protobuf.Value.newBuilder().setStringValue(value).build();
    }

    private static com.google.protobuf.Value num(double value) {
        return com.google.protobuf.Value.newBuilder().setNumberValue(value).build();
    }

    private static Header header(String key, String value) {
        return Header.newBuilder().setKey(key).addValues(value).build();
    }

    @Test
    void heapStaysFlatOverManyPlans() throws Exception {
        String calls = System.getenv("DATALAKE_TEST_PLAN_CALLS");
        assumeTrue(calls != null && !calls.isEmpty(), "DATALAKE_TEST_PLAN_CALLS is not set");
        int n = Integer.parseInt(calls);
        String endpoint = System.getenv("DATALAKE_TEST_S3_ENDPOINT");
        boolean s3 = endpoint != null && !endpoint.isEmpty();
        String bucket = System.getenv("DATALAKE_TEST_S3_BUCKET");
        String prefix = "datalake_agent_mem/" + UUID.randomUUID();
        String location = s3 ? "s3://" + bucket + "/" + prefix : dir.toUri() + "mem";
        List<Header> volume = new ArrayList<>();
        org.apache.cloudberry.dlagent.proto.StorageConfig.Builder keys =
                org.apache.cloudberry.dlagent.proto.StorageConfig.newBuilder();
        if (s3) {
            volume.add(header("endpoint", endpoint));
            keys.putCredentials("access_key_id", System.getenv("DATALAKE_TEST_S3_ACCESS_KEY"));
            keys.putCredentials("secret_access_key", System.getenv("DATALAKE_TEST_S3_SECRET_KEY"));
        }
        org.apache.cloudberry.dlagent.proto.StorageConfig storage = keys.build();

        VersionInfo versions = new VersionInfo("1.0.0", "1.0.0");
        FileIOCache ios = new FileIOCache();
        IcebergCatalogGrpcService service = new IcebergCatalogGrpcService(
                new IcebergTables(ios, new OperationClaims()), new RequestOptionMapper());
        String name = InProcessServerBuilder.generateName();
        Server server = InProcessServerBuilder.forName(name)
                .addService(ServerInterceptors.intercept(service, AgentServer.businessChain(versions, null, () -> true)))
                .build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).build();
        try {
            var stub = IcebergCatalogServiceGrpc.newBlockingStub(Calls.withClientVersion(channel, "1.0.0"));
            List<Header> createHeaders = new ArrayList<>(volume);
            createHeaders.add(header("table_location", location));
            CreateTableResponse created = stub.createTable(CreateTableRequest.newBuilder().setTable(TABLE)
                    .addAllHeaders(createHeaders).setStorage(storage).setOperationId("create")
                    .setSchema(org.apache.cloudberry.dlagent.proto.Schema.newBuilder().setJson(
                            "{\"type\":\"struct\",\"schema-id\":0,\"fields\":[{\"id\":1,"
                                    + "\"name\":\"id\",\"required\":false,\"type\":\"long\"}]}"))
                    .build());
            // 200 data files in two appends, and a delete file over them.
            String head = created.getMetadataLocation();
            for (int a = 0; a < 2; a++) {
                List<Header> h = new ArrayList<>(volume);
                h.add(header("metadata_location", head));
                AppendRequest.Builder append = AppendRequest.newBuilder().setTable(TABLE).addAllHeaders(h).setStorage(storage)
                        .setOperationId("append-" + a).setExpectedTableUuid(created.getTableUuid());
                for (int i = 0; i < 100; i++) {
                    append.addDataFiles(FileMeta.newBuilder().setPath(location + "/data/" + a + "-" + i
                            + ".parquet").setFileSize(64L << 20).setRecordCount(1000)
                            .setFormat(org.apache.cloudberry.dlagent.proto.FileFormat.FILE_FORMAT_PARQUET)
                            .setContent(org.apache.cloudberry.dlagent.proto.FileContent.FILE_CONTENT_DATA));
                }
                head = stub.append(append.build()).getStagingId();
            }
            List<Header> h = new ArrayList<>(volume);
            h.add(header("metadata_location", head));
            long snapshot = stub.loadTable(org.apache.cloudberry.dlagent.proto.LoadTableRequest.newBuilder()
                    .setTable(TABLE).addAllHeaders(h).setStorage(storage).build()).getSnapshotId();
            head = stub.update(UpdateRequest.newBuilder().setTable(TABLE).addAllHeaders(h).setStorage(storage)
                    .addDataFiles(FileMeta.newBuilder().setPath(location + "/data/del.parquet")
                            .setFileSize(1000).setRecordCount(10)
                            .setFormat(org.apache.cloudberry.dlagent.proto.FileFormat.FILE_FORMAT_PARQUET)
                            .setContent(org.apache.cloudberry.dlagent.proto.FileContent.FILE_CONTENT_POSITION_DELETES))
                    .setStartingSnapshotId(snapshot).setOperationId("delete")
                    .setExpectedTableUuid(created.getTableUuid()).build()).getStagingId();

            GetFragmentRequest plan = GetFragmentRequest.newBuilder().setTable(TABLE).addAllHeaders(volume).setStorage(storage)
                    .setMetadataLocation(head).setBatchSizeHint(64)
                    .setScanOptions(com.google.protobuf.Struct.newBuilder()
                            .putFields("split_size", str(Long.toString(32L << 20))))
                    .setFilter(FilterExpr.newBuilder().setOp(FilterExpr.Op.NOT_NULL).setFieldId(1))
                    .build();
            long started = System.nanoTime();
            long first = 0;
            long last = 0;
            int step = Math.max(1, n / 10);
            System.out.printf("[PlanMemoryTest] %d plans against %s, 200 files x 2 splits each%n", n,
                    s3 ? "MinIO" : "the local file system");
            for (int i = 1; i <= n; i++) {
                int fragments = 0;
                for (Iterator<FragmentBatch> it = stub.getFragment(plan); it.hasNext(); ) {
                    fragments += it.next().getFragmentsCount();
                }
                assertEquals(400, fragments);
                if (i % step == 0) {
                    long heap = heapAfterGc();
                    if (i == step) {
                        first = heap;
                    }
                    last = heap;
                    System.out.printf("[PlanMemoryTest] after %6d plans: heap %7.1f MB, threads %d,"
                                    + " leases %d, %.1f s%n", i, heap / 1048576.0,
                            Thread.activeCount(), ios.activeLeases(), (System.nanoTime() - started) / 1e9);
                }
            }
            assertEquals(0, ios.activeLeases());
            assertTrue(last - first < ALLOWED_GROWTH, String.format(
                    "heap grew %.1f MB between the first and the last tenth", (last - first) / 1048576.0));
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
            ios.close();
            if (s3) {
                try (S3Client client = S3Client.builder().endpointOverride(URI.create(endpoint))
                        .region(Region.US_EAST_1).forcePathStyle(true)
                        .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                                System.getenv("DATALAKE_TEST_S3_ACCESS_KEY"),
                                System.getenv("DATALAKE_TEST_S3_SECRET_KEY")))).build()) {
                    client.listObjectsV2Paginator(ListObjectsV2Request.builder().bucket(bucket).prefix(prefix)
                            .build()).contents().forEach(o ->
                            client.deleteObject(b -> b.bucket(bucket).key(o.key())));
                }
            }
        }
    }
}
