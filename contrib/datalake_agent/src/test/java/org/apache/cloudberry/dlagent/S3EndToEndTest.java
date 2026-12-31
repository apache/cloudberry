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
package org.apache.cloudberry.dlagent;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.health.v1.HealthCheckRequest;
import io.grpc.health.v1.HealthCheckResponse.ServingStatus;
import io.grpc.health.v1.HealthGrpc;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.MetadataUtils;
import org.apache.cloudberry.dlagent.config.AgentConfig;
import org.apache.cloudberry.dlagent.grpc.RequestContextInterceptor;
import org.apache.cloudberry.dlagent.grpc.UdsClient;
import org.apache.cloudberry.dlagent.grpc.VersionInfo;
import org.apache.cloudberry.dlagent.iceberg.TableViewKeys;
import org.apache.cloudberry.dlagent.proto.AppendRequest;
import org.apache.cloudberry.dlagent.proto.CreateTableRequest;
import org.apache.cloudberry.dlagent.proto.CreateTableResponse;
import org.apache.cloudberry.dlagent.proto.DropTableRequest;
import org.apache.cloudberry.dlagent.proto.ErrorDetail;
import org.apache.cloudberry.dlagent.proto.FileGroup;
import org.apache.cloudberry.dlagent.proto.FileMeta;
import org.apache.cloudberry.dlagent.proto.FilterExpr;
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
import org.apache.cloudberry.dlagent.proto.TypedValue;
import org.apache.cloudberry.dlagent.proto.UpdateRequest;
import org.apache.cloudberry.dlagent.proto.UpdateResponse;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The agent as datalake_fdw reaches it -- its own JVM, over its socket,
 * logging at DEBUG -- against an S3 service and nothing else: MinIO by hand,
 * SeaweedFS in CI.
 *
 * It runs where the same variables as datalake_fdw's S3 tests name a
 * service: DATALAKE_TEST_S3_ENDPOINT, _BUCKET, _ACCESS_KEY, _SECRET_KEY, and
 * optionally _REGION and _PATH_STYLE.  Elsewhere it is skipped.  Each run
 * works under a prefix of its own and removes it afterwards.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class S3EndToEndTest {
    private static final String ENDPOINT = System.getenv("DATALAKE_TEST_S3_ENDPOINT");
    private static final String BUCKET = System.getenv("DATALAKE_TEST_S3_BUCKET");
    private static final String ACCESS_KEY = System.getenv("DATALAKE_TEST_S3_ACCESS_KEY");
    private static final String SECRET_KEY = System.getenv("DATALAKE_TEST_S3_SECRET_KEY");
    private static final String REGION = env("DATALAKE_TEST_S3_REGION", "us-east-1");
    private static final String PATH_STYLE = env("DATALAKE_TEST_S3_PATH_STYLE", "true");
    private static final String PREFIX = "datalake_agent_e2e/" + UUID.randomUUID();
    private static final TableIdentifier TABLE = TableIdentifier.newBuilder()
            .setPrefix("cat").addNamespace("ns").setName("e2e").build();

    private static Path dir;
    private static Path console;
    private static Path logDirectory;
    private static Process agent;
    private static UdsClient client;
    private static IcebergCatalogServiceGrpc.IcebergCatalogServiceBlockingStub stub;
    private static S3Client s3;

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isEmpty() ? fallback : value;
    }

    @BeforeAll
    static void start() throws Exception {
        assumeTrue(ENDPOINT != null && !ENDPOINT.isEmpty() && BUCKET != null && ACCESS_KEY != null
                && SECRET_KEY != null, "DATALAKE_TEST_S3_* is not set; no S3 service to test against");
        // The log under target/, so that it outlives a failed run for reading.
        Path out = Files.createDirectories(Path.of("target", "s3-e2e").toAbsolutePath());
        console = out.resolve("agent.console");
        logDirectory = out.resolve("log");
        if (Files.isDirectory(logDirectory)) {
            try (Stream<Path> old = Files.list(logDirectory)) {
                for (Path file : old.toList()) {
                    Files.delete(file);
                }
            }
        }
        dir = Files.createTempDirectory("dlagent-e2e");
        Path socket = dir.resolve("agent.sock");
        agent = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"), Main.class.getName(),
                "--" + AgentConfig.UDS_PATH + "=" + socket,
                "--" + AgentConfig.LOG_PATH + "=" + logDirectory,
                "--" + AgentConfig.LOG_LEVEL + "=debug")
                .redirectErrorStream(true).redirectOutput(console.toFile()).start();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (true) {
            assertTrue(agent.isAlive(), "the agent exited:\n" + agentLog());
            assertTrue(System.nanoTime() < deadline, "the agent did not start:\n" + agentLog());
            if (Files.exists(socket)) {
                if (client == null) {
                    client = UdsClient.connect(socket);
                }
                try {
                    if (HealthGrpc.newBlockingStub(client.channel).withDeadlineAfter(1, TimeUnit.SECONDS)
                            .check(HealthCheckRequest.getDefaultInstance()).getStatus()
                            == ServingStatus.SERVING) {
                        break;
                    }
                } catch (StatusRuntimeException notYet) {
                    // Not accepting yet.
                }
            }
            Thread.sleep(20);
        }
        Metadata version = new Metadata();
        version.put(RequestContextInterceptor.CLIENT_VERSION_KEY, VersionInfo.load().serverVersion());
        stub = IcebergCatalogServiceGrpc.newBlockingStub(client.channel)
                .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(version));
        s3 = S3Client.builder().endpointOverride(URI.create(ENDPOINT)).region(Region.of(REGION))
                .forcePathStyle(Boolean.parseBoolean(PATH_STYLE))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(ACCESS_KEY, SECRET_KEY)))
                .build();
    }

    @AfterAll
    static void stop() throws Exception {
        if (s3 != null) {
            for (S3Object object : list("")) {
                s3.deleteObject(b -> b.bucket(BUCKET).key(object.key()));
            }
            assertTrue(list("").isEmpty(), "the run's prefix is left behind");
            s3.close();
        }
        if (client != null) {
            client.close();
        }
        if (agent != null) {
            agent.destroy();
            if (!agent.waitFor(10, TimeUnit.SECONDS)) {
                agent.destroyForcibly();
            }
        }
    }

    /* What the agent printed, then its log files. */
    private static String agentLog() throws IOException {
        StringBuilder text = new StringBuilder(Files.readString(console));
        if (Files.isDirectory(logDirectory)) {
            try (Stream<Path> files = Files.list(logDirectory)) {
                for (Path file : files.sorted().toList()) {
                    text.append(Files.readString(file));
                }
            }
        }
        return text.toString();
    }

    /* The one line a refused call left in the log, under the correlation id its client was given. */
    private static String failureLine(String log, StatusRuntimeException refused) throws IOException {
        String id = StatusProto.fromThrowable(refused).getDetails(0).unpack(ErrorDetail.class).getCorrelationId();
        List<String> lines = log.lines().filter(line -> line.contains("call failed; correlation_id=" + id + ","))
                .toList();
        assertEquals(1, lines.size(), "correlation id " + id + " is not in the agent log once:\n" + log);
        return lines.get(0);
    }

    private static List<S3Object> list(String under) {
        List<S3Object> result = new ArrayList<>();
        s3.listObjectsV2Paginator(ListObjectsV2Request.builder().bucket(BUCKET)
                .prefix(PREFIX + "/" + under).build()).contents().forEach(result::add);
        return result;
    }

    private static long metadataFiles(String table) {
        return list(table + "/metadata/").stream().filter(o -> o.key().endsWith(".metadata.json")).count();
    }

    /*
     * What datalake_fdw sends: the volume's server options as headers, and
     * its user mapping's keys in the request's StorageConfig.
     */
    private static List<Header> volume() {
        return new ArrayList<>(List.of(
                header("endpoint", ENDPOINT), header("region", REGION),
                header("path_style_access", PATH_STYLE)));
    }

    private static StorageConfig keys(String secret) {
        return StorageConfig.newBuilder().putCredentials("access_key_id", ACCESS_KEY)
                .putCredentials("secret_access_key", secret).build();
    }

    private static List<Header> storage(String key, String value) {
        List<Header> headers = volume();
        headers.add(header(key, value));
        return headers;
    }

    private static Header header(String key, String value) {
        return Header.newBuilder().setKey(key).addValues(value).build();
    }

    private static String location(String table) {
        return "s3://" + BUCKET + "/" + PREFIX + "/" + table;
    }

    private static FileMeta data(String table, String name, long size, long rows) {
        return FileMeta.newBuilder().setPath(location(table) + "/data/" + name)
                .setFormat(org.apache.cloudberry.dlagent.proto.FileFormat.FILE_FORMAT_PARQUET).setContent(org.apache.cloudberry.dlagent.proto.FileContent.FILE_CONTENT_DATA)
                .setFileSize(size).setRecordCount(rows).build();
    }

    /* An object where a table file is reported, so that a purge has it to delete. */
    private static void put(String table, String name) {
        s3.putObject(b -> b.bucket(BUCKET).key(PREFIX + "/" + table + "/data/" + name),
                RequestBody.fromString("not really parquet: " + name));
    }

    private static CreateTableResponse create(String table) {
        return stub.createTable(CreateTableRequest.newBuilder().setTable(TABLE)
                .setStorage(keys(SECRET_KEY)).addAllHeaders(storage("table_location", location(table)))
                .setSchema(Schema.newBuilder().setJson("{\"type\":\"struct\",\"schema-id\":0,"
                        + "\"fields\":[{\"id\":1,\"name\":\"id\",\"required\":false,\"type\":\"long\"}]}"))
                .setOperationId("create-" + table).build());
    }

    @Test
    @Order(1)
    void createLoadPlanAndStageAgainstS3() throws Exception {
        CreateTableResponse created = create("t1");
        String v0 = created.getMetadataLocation();
        assertTrue(v0.startsWith(location("t1") + "/metadata/00000-"), v0);
        assertEquals(v0, create("t1").getMetadataLocation(), "a retried create is the first one");

        LoadTableResponse loaded = stub.loadTable(LoadTableRequest.newBuilder().setTable(TABLE)
                .setStorage(keys(SECRET_KEY)).addAllHeaders(storage("metadata_location", v0)).build());
        assertEquals(created.getTableUuid(), loaded.getTableUuid());
        assertTrue(stub.tableExists(TableExistsRequest.newBuilder().setTable(TABLE)
                .setStorage(keys(SECRET_KEY)).addAllHeaders(storage("metadata_location", v0)).build()).getExists());
        assertFalse(stub.tableExists(TableExistsRequest.newBuilder().setTable(TABLE)
                .setStorage(keys(SECRET_KEY)).addAllHeaders(storage("metadata_location", location("t1") + "/metadata/00042-no.metadata.json"))
                .build()).getExists());

        // A staged append, retried with the same operation_id: one metadata file.
        AppendRequest.Builder append = AppendRequest.newBuilder().setTable(TABLE)
                .setStorage(keys(SECRET_KEY)).addAllHeaders(storage("metadata_location", v0))
                .setOperationId("insert-1").setExpectedTableUuid(created.getTableUuid());
        for (int i = 0; i < 10; i++) {
            put("t1", "f" + i + ".parquet");
            append.addDataFiles(data("t1", "f" + i + ".parquet", 4096, 100));
        }
        String v1 = stub.append(append.build()).getStagingId();
        for (int retry = 0; retry < 3; retry++) {
            assertEquals(v1, stub.append(append.build()).getStagingId());
        }
        assertEquals(2, metadataFiles("t1"), "the create, and one staged append however often retried");

        GetStatisticsResponse stats = stub.getStatistics(GetStatisticsRequest.newBuilder().setTable(TABLE)
                .setStorage(keys(SECRET_KEY)).addAllHeaders(storage("metadata_location", v1)).build());
        assertEquals("1000", stats.getStatistics().getFieldsOrThrow(TableViewKeys.Statistics.RECORD_COUNT).getStringValue());

        put("t1", "del-1.parquet");
        UpdateResponse updated = stub.update(UpdateRequest.newBuilder().setTable(TABLE)
                .setStorage(keys(SECRET_KEY)).addAllHeaders(storage("metadata_location", v1))
                .addDataFiles(FileMeta.newBuilder().setPath(location("t1") + "/data/del-1.parquet")
                        .setFileSize(100).setRecordCount(3)
                        .setFormat(org.apache.cloudberry.dlagent.proto.FileFormat.FILE_FORMAT_PARQUET)
                        .setContent(org.apache.cloudberry.dlagent.proto.FileContent.FILE_CONTENT_POSITION_DELETES))
                .setStartingSnapshotId(stats.getSnapshotId())
                .setOperationId("delete-1").setExpectedTableUuid(created.getTableUuid()).build());
        String v2 = updated.getStagingId();
        assertNotEquals(v1, v2);
        assertEquals(3, metadataFiles("t1"));

        int fragments = 0;
        for (var it = stub.getFragment(GetFragmentRequest.newBuilder().setTable(TABLE)
                .addAllHeaders(volume()).setStorage(keys(SECRET_KEY))
                .setMetadataLocation(v2).setBatchSizeHint(3)
                .setFilter(FilterExpr.newBuilder().setOp(FilterExpr.Op.GT).setFieldId(1)
                        .addLiterals(TypedValue.newBuilder().setI64(5)))
                .build()); it.hasNext(); ) {
            FragmentBatch batch = it.next();
            assertEquals(1, batch.getDeletePoolCount());
            assertTrue(batch.getFragments(0).hasResidual());
            fragments += batch.getFragmentsCount();
        }
        assertEquals(10, fragments);

        List<FileGroup> groups = new ArrayList<>();
        stub.planFileGroups(PlanFileGroupsRequest.newBuilder().setTable(TABLE)
                .setStorage(keys(SECRET_KEY)).addAllHeaders(storage("metadata_location", v2)).build()).forEachRemaining(groups::add);
        assertEquals(1, groups.size());
        assertEquals(10, groups.get(0).getDataFilesCount());

        StatusRuntimeException conflict = assertThrows(StatusRuntimeException.class, () -> stub.update(
                UpdateRequest.newBuilder().setTable(TABLE).setStorage(keys(SECRET_KEY)).addAllHeaders(storage("metadata_location", v2))
                        .addDataFiles(FileMeta.newBuilder().setPath(location("t1") + "/data/del-2.parquet")
                                .setFileSize(100).setRecordCount(1)
                                .setFormat(org.apache.cloudberry.dlagent.proto.FileFormat.FILE_FORMAT_PARQUET)
                                .setContent(org.apache.cloudberry.dlagent.proto.FileContent.FILE_CONTENT_POSITION_DELETES))
                        .setStartingSnapshotId(stats.getSnapshotId())
                        .setOperationId("delete-2").setExpectedTableUuid(created.getTableUuid()).build()));
        assertEquals(Status.Code.ABORTED, conflict.getStatus().getCode());

        // A file of an S3 table on the agent's own disk is not the table's to name.
        StatusRuntimeException local = assertThrows(StatusRuntimeException.class, () -> stub.append(
                AppendRequest.newBuilder().setTable(TABLE).setStorage(keys(SECRET_KEY))
                        .addAllHeaders(storage("metadata_location", v2))
                        .addDataFiles(data("t1", "x.parquet", 1, 1).toBuilder()
                                .setPath("file:///tmp/" + PREFIX + "/x.parquet"))
                        .setOperationId("insert-local").setExpectedTableUuid(created.getTableUuid()).build()));
        assertEquals(Status.Code.INVALID_ARGUMENT, local.getStatus().getCode());

        assertEquals(11, list("t1/data/").size(), "ten data files and a delete file to purge");
        stub.dropTable(DropTableRequest.newBuilder().setTable(TABLE)
                .setStorage(keys(SECRET_KEY)).addAllHeaders(storage("metadata_location", v2)).setPurge(true)
                .setExpectedTableUuid(created.getTableUuid()).build());
        assertEquals(0, metadataFiles("t1"), "a purge removes every version in the log");
        assertEquals(List.of(), list("t1/").stream().map(S3Object::key).toList(),
                "a purge removes the data, delete, manifest and metadata files: nothing of the table is left");
    }

    private static String key(String location) {
        String bucket = "s3://" + BUCKET + "/";
        assertTrue(location.startsWith(bucket), location);
        return location.substring(bucket.length());
    }

    private static ErrorDetail detail(StatusRuntimeException refused) throws IOException {
        return StatusProto.fromThrowable(refused).getDetails(0).unpack(ErrorDetail.class);
    }

    /*
     * A message as the agent sends it: the request's keys scrubbed wherever
     * they appear, longest first.  A test service's key may be a plain word
     * that a location holds -- "datalake" in "datalake-test".
     */
    private static String asSent(String message) {
        String sent = message;
        for (String secret : java.util.stream.Stream.of(ACCESS_KEY, SECRET_KEY)
                .sorted(java.util.Comparator.comparingInt(String::length).reversed()).toList()) {
            sent = sent.replace(secret, "[REDACTED]");
        }
        return sent;
    }

    /*
     * A table's files are on the storage its metadata is on.  An S3 table
     * whose metadata names a file:// manifest list is refused, and the agent
     * does not open the local file: the answer is the same whether it is
     * there or not, and a real manifest list there is not read.  An S3
     * location with a '?' is refused before anything is written, as S3 would
     * read another key than it was written under.  NOT_FOUND says whether
     * the version is missing or a file it references.
     */
    @Test
    @Order(2)
    void aTableIsKeptToItsOwnStorage() throws Exception {
        CreateTableResponse created = create("t4");
        put("t4", "a.parquet");
        String v1 = stub.append(AppendRequest.newBuilder().setTable(TABLE).setStorage(keys(SECRET_KEY))
                .addAllHeaders(storage("metadata_location", created.getMetadataLocation()))
                .addDataFiles(data("t4", "a.parquet", 4096, 100))
                .setOperationId("insert-1").setExpectedTableUuid(created.getTableUuid()).build()).getStagingId();

        ObjectNode metadata = (ObjectNode) new ObjectMapper().readTree(
                s3.getObjectAsBytes(b -> b.bucket(BUCKET).key(key(v1))).asUtf8String());
        ObjectNode snapshot = (ObjectNode) metadata.withArray("snapshots").get(0);
        String s3List = snapshot.get("manifest-list").asText();
        Path localList = dir.resolve("snap-on-the-agents-disk.avro");
        snapshot.put("manifest-list", localList.toUri().toString());
        String local = location("t4") + "/metadata/00002-local-list.metadata.json";
        s3.putObject(b -> b.bucket(BUCKET).key(key(local)), RequestBody.fromString(metadata.toString()));

        List<String> answers = new ArrayList<>();
        for (boolean there : new boolean[] {false, true}) {
            if (there) {
                // The table's own manifest list: read, it would plan.
                Files.write(localList, s3.getObjectAsBytes(b -> b.bucket(BUCKET).key(key(s3List))).asByteArray());
            }
            StatusRuntimeException scan = assertThrows(StatusRuntimeException.class, () -> stub.getFragment(
                    GetFragmentRequest.newBuilder().setTable(TABLE).addAllHeaders(volume())
                            .setStorage(keys(SECRET_KEY)).setMetadataLocation(local).build()).hasNext());
            StatusRuntimeException purge = assertThrows(StatusRuntimeException.class, () -> stub.dropTable(
                    DropTableRequest.newBuilder().setTable(TABLE).setStorage(keys(SECRET_KEY))
                            .addAllHeaders(storage("metadata_location", local)).setPurge(true)
                            .setExpectedTableUuid(created.getTableUuid()).build()));
            for (StatusRuntimeException refused : List.of(scan, purge)) {
                answers.add(refused.getStatus().getCode() + ": " + detail(refused).getMessage());
            }
        }
        String refused = "INVALID_ARGUMENT: " + asSent("the table at " + local + " references a local file "
                + localList.toUri() + "; a table's files have to be on the storage its metadata is on");
        assertEquals(java.util.Collections.nCopies(4, refused), answers);
        assertEquals(1, list("t4/data/").size(), "the purge deleted nothing");

        // '?' in an S3 location: refused, and nothing is written.
        StatusRuntimeException query = assertThrows(StatusRuntimeException.class, () -> stub.createTable(
                CreateTableRequest.newBuilder().setTable(TABLE).setStorage(keys(SECRET_KEY))
                        .addAllHeaders(storage("metadata_location",
                                location("t5") + "/metadata/00000-x.metadata.json?x"))
                        .setSchema(Schema.newBuilder().setJson("{\"type\":\"struct\",\"schema-id\":0,"
                                + "\"fields\":[{\"id\":1,\"name\":\"id\",\"required\":false,\"type\":\"long\"}]}"))
                        .setOperationId("create-t5").build()));
        assertEquals(Status.Code.INVALID_ARGUMENT, query.getStatus().getCode(), query.toString());
        assertEquals(List.of(), list("t5/"));

        // NOT_FOUND: the version, or a file it references.
        String none = location("t4") + "/metadata/00042-none.metadata.json";
        StatusRuntimeException noVersion = assertThrows(StatusRuntimeException.class, () -> stub.loadTable(
                LoadTableRequest.newBuilder().setTable(TABLE).setStorage(keys(SECRET_KEY))
                        .addAllHeaders(storage("metadata_location", none)).build()));
        assertEquals(Status.Code.NOT_FOUND, noVersion.getStatus().getCode());
        assertEquals(asSent("there is no table metadata at " + none), detail(noVersion).getMessage());
        s3.deleteObject(b -> b.bucket(BUCKET).key(key(s3List)));
        StatusRuntimeException noList = assertThrows(StatusRuntimeException.class, () -> stub.getFragment(
                GetFragmentRequest.newBuilder().setTable(TABLE).addAllHeaders(volume())
                        .setStorage(keys(SECRET_KEY)).setMetadataLocation(v1).build()).hasNext());
        assertEquals(Status.Code.NOT_FOUND, noList.getStatus().getCode());
        assertEquals(asSent("a table file referenced by " + v1 + " was not found"), detail(noList).getMessage());
    }

    /* Last, so that the log it reads holds everything the run did. */
    @Test
    @Order(3)
    void wrongCredentialsArePermissionDeniedAndNeverLogged() throws Exception {
        String wrongSecret = "WRONGSECRET" + UUID.randomUUID().toString().replace("-", "");
        List<Header> headers = new ArrayList<>(storage("metadata_location",
                location("t2") + "/metadata/00000-x.metadata.json"));
        StatusRuntimeException denied = assertThrows(StatusRuntimeException.class, () -> stub.loadTable(
                LoadTableRequest.newBuilder().setTable(TABLE).addAllHeaders(headers)
                        .setStorage(keys(wrongSecret)).build()));
        assertEquals(Status.Code.PERMISSION_DENIED, denied.getStatus().getCode(), denied.toString());
        assertFalse(denied.getStatus().getDescription().contains(wrongSecret));
        // The same refusal met by a scan, on GetFragment's stream.
        StatusRuntimeException deniedScan = assertThrows(StatusRuntimeException.class, () -> stub.getFragment(
                GetFragmentRequest.newBuilder().setTable(TABLE).addAllHeaders(volume())
                        .setStorage(keys(wrongSecret))
                        .setMetadataLocation(location("t2") + "/metadata/00000-x.metadata.json").build())
                .hasNext());
        assertEquals(Status.Code.PERMISSION_DENIED, deniedScan.getStatus().getCode(), deniedScan.toString());
        assertFalse(deniedScan.getStatus().getDescription().contains(wrongSecret));

        // Everything this run did, at DEBUG: no credential, in clear or in hex.
        Thread.sleep(200);
        String output = agentLog();
        assertTrue(output.contains("DEBUG"), "the agent logged at DEBUG");
        assertTrue(output.contains("[REDACTED]"), "the request dumps were scrubbed");
        List<String> secrets = new ArrayList<>(List.of(SECRET_KEY, wrongSecret));
        /*
         * An access key id is an identifier more than a secret, and a test
         * service's may be a plain word -- MinIO's here is "datalake", which
         * every line naming the agent's own packages contains.  A real one
         * (20 characters) is checked.
         */
        if (ACCESS_KEY.length() >= 16) {
            secrets.add(ACCESS_KEY);
        }
        for (String secret : secrets) {
            assertFalse(output.contains(secret), "a credential reached the agent log");
            assertFalse(output.contains(HexFormat.of().formatHex(secret.getBytes(StandardCharsets.UTF_8))),
                    "a credential reached the agent log as hex");
        }

        /*
         * Yet each refusal is in it, at INFO, under the correlation id its
         * client was given.  The RPC is matched without its package, which
         * an access key id like the one above redacts there too.
         */
        String load = failureLine(output, denied);
        assertTrue(load.contains(" INFO ") && load.contains(".IcebergCatalogService/LoadTable"
                + ", code=PERMISSION_DENIED, business_code=BUSINESS_ERROR_PERMISSION_DENIED"), load);
        String scan = failureLine(output, deniedScan);
        assertTrue(scan.contains(" INFO ") && scan.contains(".IcebergCatalogService/GetFragment"
                + ", code=PERMISSION_DENIED, business_code=BUSINESS_ERROR_PERMISSION_DENIED"), scan);
    }
}
