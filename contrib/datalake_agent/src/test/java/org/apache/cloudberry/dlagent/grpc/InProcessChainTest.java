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

import io.grpc.Channel;
import io.grpc.Context;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.health.v1.HealthCheckRequest;
import io.grpc.health.v1.HealthCheckResponse;
import io.grpc.health.v1.HealthGrpc;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.protobuf.services.HealthStatusManager;
import io.grpc.stub.StreamObserver;
import org.apache.cloudberry.dlagent.error.AgentException;
import org.apache.cloudberry.dlagent.error.RequestCancellation;
import org.apache.cloudberry.dlagent.grpc.service.CatalogManagementGrpcService;
import org.apache.cloudberry.dlagent.grpc.service.IcebergCatalogGrpcService;
import org.apache.cloudberry.dlagent.iceberg.FileIOCache;
import org.apache.cloudberry.dlagent.iceberg.IcebergTables;
import org.apache.cloudberry.dlagent.iceberg.OperationClaims;
import org.apache.cloudberry.dlagent.mapper.RequestOptionMapper;
import org.apache.cloudberry.dlagent.proto.BusinessErrorCode;
import org.apache.cloudberry.dlagent.proto.CatalogManagementServiceGrpc;
import org.apache.cloudberry.dlagent.proto.ErrorDetail;
import org.apache.cloudberry.dlagent.proto.IcebergCatalogServiceGrpc;
import org.apache.cloudberry.dlagent.proto.LoadTableRequest;
import org.apache.cloudberry.dlagent.proto.LoadTableResponse;
import org.apache.cloudberry.dlagent.proto.TableExistsRequest;
import org.apache.cloudberry.dlagent.proto.TableExistsResponse;
import org.apache.cloudberry.dlagent.security.CredentialScrubbingPolicy;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.appender.rewrite.RewriteAppender;
import org.apache.logging.log4j.core.config.AppenderRef;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The interceptor chains AgentServer mounts, driven in-process: version
 * handshake, ErrorDetail on every failure, UNIMPLEMENTED naming each RPC.
 */
class InProcessChainTest {
    /* A newer contract than the build's, so "older than the minimum" is testable. */
    private static final VersionInfo VERSIONS = new VersionInfo("1.3.0", "1.2.0");
    private static final String SECRET = "FAKEKEYTHATMUSTNOTLEAK";

    /* Serves health, catalog management and a test service that throws. */
    private Server server;
    private ManagedChannel channel;
    /*
     * Serves the real IcebergCatalogService.  The default request of every
     * RPC names its table by name alone, which needs a catalog, so each
     * answers UNIMPLEMENTED.
     */
    private Server unimplementedServer;
    private ManagedChannel unimplementedChannel;

    @BeforeEach
    void start() throws Exception {
        HealthStatusManager health = new HealthStatusManager();
        IcebergCatalogServiceGrpc.IcebergCatalogServiceImplBase failing =
                new IcebergCatalogServiceGrpc.IcebergCatalogServiceImplBase() {
                    @Override
                    public void loadTable(LoadTableRequest request,
                                          StreamObserver<LoadTableResponse> observer) {
                        if (request.getTable().getName().equals("agent")) {
                            throw AgentException.invalidArgument("table name \"agent\" is reserved");
                        }
                        if (request.getTable().getName().equals("leaky")) {
                            // Repeats a credential of the request where no pattern would find it.
                            throw AgentException.invalidArgument("the storage refused key "
                                    + request.getStorage().getCredentialsOrThrow("secret_access_key"));
                        }
                        throw new IllegalStateException("boom: secret_access_key=" + SECRET);
                    }

                    @Override
                    public void tableExists(TableExistsRequest request,
                                            StreamObserver<TableExistsResponse> observer) {
                        observer.onNext(TableExistsResponse.newBuilder().setExists(true).build());
                        observer.onCompleted();
                    }
                };
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name)
                .addService(ServerInterceptors.intercept(health.getHealthService(),
                        AgentServer.healthChain(VERSIONS, null)))
                .addService(ServerInterceptors.intercept(new CatalogManagementGrpcService(),
                        AgentServer.businessChain(VERSIONS, null, () -> true)))
                .addService(ServerInterceptors.intercept(failing, AgentServer.businessChain(VERSIONS, null, () -> true)))
                .build().start();
        channel = InProcessChannelBuilder.forName(name).build();
        String unimplementedName = InProcessServerBuilder.generateName();
        unimplementedServer = InProcessServerBuilder.forName(unimplementedName)
                .addService(ServerInterceptors.intercept(new IcebergCatalogGrpcService(
                                new IcebergTables(new FileIOCache(), new OperationClaims()),
                                new RequestOptionMapper()),
                        AgentServer.businessChain(VERSIONS, null, () -> true)))
                .build().start();
        unimplementedChannel = InProcessChannelBuilder.forName(unimplementedName).build();
    }

    @AfterEach
    void stop() {
        channel.shutdownNow();
        server.shutdownNow();
        unimplementedChannel.shutdownNow();
        unimplementedServer.shutdownNow();
    }

    @Test
    void everyBusinessRpcWithoutALocationIsUnimplementedNamingItself() {
        Channel client = Calls.withClientVersion(unimplementedChannel, "1.3.0");
        List<MethodDescriptor<?, ?>> methods = new ArrayList<>();
        IcebergCatalogServiceGrpc.getServiceDescriptor().getMethods().forEach(methods::add);
        assertEquals(12, methods.size());
        for (MethodDescriptor<?, ?> method : methods) {
            Calls.Outcome outcome = Calls.call(client, method);
            assertEquals(Status.Code.UNIMPLEMENTED, outcome.status().getCode(), method.getFullMethodName());
            assertTrue(outcome.status().getDescription().contains(method.getFullMethodName()),
                    outcome.status().getDescription());
            ErrorDetail detail = outcome.detail();
            assertEquals("UNIMPLEMENTED", detail.getCode());
            assertEquals(BusinessErrorCode.BUSINESS_ERROR_UNSPECIFIED, detail.getBusinessCode());
            assertTrue(detail.getMessage().contains(method.getBareMethodName()), detail.getMessage());
            assertFalse(detail.getCorrelationId().isEmpty());
            assertEquals("1.3.0", outcome.metadata(VersionInterceptor.SERVER_VERSION_KEY));
            assertEquals("1.2.0", outcome.metadata(VersionInterceptor.MIN_CLIENT_VERSION_KEY));
        }
    }

    @Test
    void catalogManagementRpcsAreUnimplementedNamingThemselves() {
        Channel client = Calls.withClientVersion(channel, "1.3.0");
        for (MethodDescriptor<?, ?> method : CatalogManagementServiceGrpc.getServiceDescriptor().getMethods()) {
            Calls.Outcome outcome = Calls.call(client, method);
            assertEquals(Status.Code.UNIMPLEMENTED, outcome.status().getCode());
            assertTrue(outcome.status().getDescription().contains(method.getFullMethodName()));
        }
    }

    @Test
    void olderClientIsRefusedNamingBothVersions() {
        Calls.Outcome outcome = Calls.call(Calls.withClientVersion(channel, "1.1.9"),
                IcebergCatalogServiceGrpc.getTableExistsMethod());
        assertEquals(Status.Code.FAILED_PRECONDITION, outcome.status().getCode());
        String message = outcome.status().getDescription();
        assertTrue(message.contains("1.1.9"), message);
        assertTrue(message.contains("1.2.0"), message);
        ErrorDetail detail = outcome.detail();
        assertEquals(ClientVersionInterceptor.ERROR_TYPE, detail.getType());
        assertEquals("1.1.9", detail.getLabelsOrThrow("client_version"));
        assertEquals("1.3.0", detail.getLabelsOrThrow("server_version"));
        assertEquals("1.2.0", detail.getLabelsOrThrow("min_client_version"));
        assertEquals("1.3.0", outcome.metadata(VersionInterceptor.SERVER_VERSION_KEY));
    }

    @Test
    void otherMajorMissingAndMalformedVersionsAreRefused() {
        for (String version : List.of("2.0.0", "0.9.0", "1.3", "abc")) {
            Calls.Outcome outcome = Calls.call(Calls.withClientVersion(channel, version),
                    IcebergCatalogServiceGrpc.getTableExistsMethod());
            assertEquals(Status.Code.FAILED_PRECONDITION, outcome.status().getCode(), version);
            assertTrue(outcome.status().getDescription().contains("1.3.0"), outcome.status().getDescription());
        }
        Calls.Outcome missing = Calls.call(channel, IcebergCatalogServiceGrpc.getTableExistsMethod());
        assertEquals(Status.Code.FAILED_PRECONDITION, missing.status().getCode());
        assertTrue(missing.status().getDescription().contains("x-cloudberry-client-version"));
    }

    @Test
    void sameMinorWithAnyPatchIsServedAndGetsResponseHeader() {
        for (String version : List.of("1.2.0", "1.2.7", "1.3.0", "1.9.0")) {
            TableExistsResponse response = IcebergCatalogServiceGrpc
                    .newBlockingStub(Calls.withClientVersion(channel, version))
                    .tableExists(TableExistsRequest.getDefaultInstance());
            assertTrue(response.getExists());
            assertEquals("1.3.0", response.getResponseHeader().getServerVersion());
            assertEquals("1.2.0", response.getResponseHeader().getMinClientVersion());
        }
    }

    @Test
    void healthAnswersWithoutClientVersionAndCarriesVersionMetadata() {
        Calls.Outcome outcome = Calls.call(channel, HealthGrpc.getCheckMethod(),
                HealthCheckRequest.newBuilder().setService("").build());
        assertTrue(outcome.status().isOk(), outcome.status().toString());
        assertEquals("1.3.0", outcome.headers().get(VersionInterceptor.SERVER_VERSION_KEY));
        assertEquals("1.2.0", outcome.headers().get(VersionInterceptor.MIN_CLIENT_VERSION_KEY));
        assertEquals(HealthCheckResponse.ServingStatus.SERVING, HealthGrpc.newBlockingStub(channel)
                .check(HealthCheckRequest.getDefaultInstance()).getStatus());
    }

    @Test
    void unexpectedExceptionBecomesInternalWithoutItsTextOrStack() {
        Calls.Outcome outcome = Calls.call(Calls.withClientVersion(channel, "1.3.0"),
                IcebergCatalogServiceGrpc.getLoadTableMethod());
        assertEquals(Status.Code.INTERNAL, outcome.status().getCode());
        ErrorDetail detail = outcome.detail();
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_INTERNAL, detail.getBusinessCode());
        String everything = outcome.status().toString() + detail + outcome.trailers();
        assertFalse(everything.contains("boom"), everything);
        assertFalse(everything.contains(SECRET), everything);
        assertFalse(everything.contains("IllegalStateException"), everything);
        assertFalse(everything.contains("\tat "), everything);
        assertTrue(detail.getMessage().contains(detail.getCorrelationId()));
    }

    @Test
    void agentExceptionKeepsItsMessageAndBusinessCode() {
        Calls.Outcome outcome = Calls.call(Calls.withClientVersion(channel, "1.3.0"),
                IcebergCatalogServiceGrpc.getLoadTableMethod(),
                LoadTableRequest.newBuilder().setTable(
                        org.apache.cloudberry.dlagent.proto.TableIdentifier.newBuilder().setName("agent")).build());
        assertEquals(Status.Code.INVALID_ARGUMENT, outcome.status().getCode());
        assertEquals(BusinessErrorCode.BUSINESS_ERROR_INVALID_ARGUMENT, outcome.detail().getBusinessCode());
        assertEquals("table name \"agent\" is reserved", outcome.detail().getMessage());
    }

    @Test
    void clientCorrelationIdIsAdoptedWhenSafe() {
        io.grpc.Metadata extra = new io.grpc.Metadata();
        extra.put(RequestContextInterceptor.CLIENT_VERSION_KEY, "1.3.0");
        extra.put(RequestContextInterceptor.CORRELATION_ID_KEY, "qd-1234:5");
        Calls.Outcome outcome = Calls.call(Calls.withMetadata(channel, extra),
                IcebergCatalogServiceGrpc.getLoadTableMethod());
        assertEquals("qd-1234:5", outcome.detail().getCorrelationId());
    }

    @Test
    void escapedCredentialsAreStructurallyRedactedBeforeTextFormat() {
        String tricky = "a\"b\\c\nd";
        org.apache.cloudberry.dlagent.proto.StorageConfig storage =
                org.apache.cloudberry.dlagent.proto.StorageConfig.newBuilder()
                        .putOptions("endpoint", "http://minio:9000")
                        .putCredentials("secret_access_key", tricky)
                        .build();
        String formatted = com.google.protobuf.TextFormat.printer()
                .shortDebugString(RequestSecrets.redact(storage));
        assertFalse(formatted.contains("a\\\"b"), formatted);
        assertFalse(formatted.contains(tricky), formatted);
        assertTrue(formatted.contains("[REDACTED]"), formatted);
        assertTrue(formatted.contains("http://minio:9000"), formatted);
    }

    /* A credential put in options rather than credentials, with or without anything in credentials. */
    @Test
    void anEscapedCredentialInOptionsIsStructurallyRedactedToo() {
        String tricky = "a\"b\\c\nd";
        org.apache.cloudberry.dlagent.proto.StorageConfig misplaced =
                org.apache.cloudberry.dlagent.proto.StorageConfig.newBuilder()
                        .putOptions("endpoint", "http://minio:9000")
                        .putOptions("secret_access_key", tricky)
                        .build();
        for (org.apache.cloudberry.dlagent.proto.StorageConfig storage : List.of(misplaced,
                misplaced.toBuilder().putCredentials("access_key_id", "id-1").build())) {
            String formatted = com.google.protobuf.TextFormat.printer()
                    .shortDebugString(RequestSecrets.redact(storage));
            assertFalse(formatted.contains("a\\\"b"), formatted);
            assertFalse(formatted.contains(tricky), formatted);
            assertFalse(formatted.contains("id-1"), formatted);
            assertTrue(formatted.contains("key: \"secret_access_key\" value: \"[REDACTED]\""), formatted);
            assertTrue(formatted.contains("http://minio:9000"), formatted);
        }
    }

    /*
     * In a Struct: a number under a credential's name is hidden too, and a
     * credential inside lists of lists is both hidden and collected for
     * scrubbing.  Only strings are collected: scrubbing every "1234" from a
     * log would do more harm than good.
     */
    @Test
    void aStructHidesEveryCredentialScalarAtAnyDepth() {
        com.google.protobuf.Value secretInLists = com.google.protobuf.Value.newBuilder()
                .setListValue(com.google.protobuf.ListValue.newBuilder().addValues(
                        com.google.protobuf.Value.newBuilder().setListValue(
                                com.google.protobuf.ListValue.newBuilder().addValues(
                                        com.google.protobuf.Value.newBuilder().setStructValue(
                                                com.google.protobuf.Struct.newBuilder().putFields("client_secret",
                                                        com.google.protobuf.Value.newBuilder()
                                                                .setStringValue("deep-secret-1").build()))))))
                .build();
        com.google.protobuf.Struct options = com.google.protobuf.Struct.newBuilder()
                .putFields("password", com.google.protobuf.Value.newBuilder().setNumberValue(4242).build())
                .putFields("nested", secretInLists)
                .putFields("region", com.google.protobuf.Value.newBuilder().setStringValue("us-east-1").build())
                .build();
        String formatted = com.google.protobuf.TextFormat.printer().shortDebugString(RequestSecrets.redact(options));
        assertFalse(formatted.contains("4242"), formatted);
        assertFalse(formatted.contains("deep-secret-1"), formatted);
        assertTrue(formatted.contains("us-east-1"), formatted);
        java.util.Set<String> collected = new java.util.HashSet<>();
        RequestSecrets.collect(options, collected);
        assertEquals(java.util.Set.of("deep-secret-1"), collected);
    }

    /* The option mapper hands the libraries a trimmed value; that form is scrubbed too. */
    @Test
    void aCredentialWithSurroundingSpaceIsCollectedTrimmedToo() {
        com.google.protobuf.Struct options = com.google.protobuf.Struct.newBuilder()
                .putFields("client_secret", com.google.protobuf.Value.newBuilder()
                        .setStringValue(" padded-secret-1\n").build())
                .putFields("password", com.google.protobuf.Value.newBuilder().setStringValue("   ").build())
                .build();
        java.util.Set<String> collected = new java.util.HashSet<>();
        RequestSecrets.collect(options, collected);
        assertEquals(java.util.Set.of(" padded-secret-1\n", "padded-secret-1"), collected);
    }

    /*
     * A duplicate request waiting in OperationClaims for the first copy of
     * the same change stops as soon as its client gives up: the interceptor
     * binds the call's cancellation, and OperationClaims sees no gRPC.
     */
    @Test
    void aWaitingDuplicateStopsWhenItsClientGivesUp() throws Exception {
        OperationClaims claims = new OperationClaims();
        CountDownLatch running = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<Throwable> waiter = new CompletableFuture<>();
        IcebergCatalogServiceGrpc.IcebergCatalogServiceImplBase duplicate =
                new IcebergCatalogServiceGrpc.IcebergCatalogServiceImplBase() {
                    @Override
                    public void tableExists(TableExistsRequest request,
                                            StreamObserver<TableExistsResponse> observer) {
                        try {
                            claims.run("t", "op", "f", "base", () -> "duplicate ran");
                            waiter.complete(null);
                        } catch (RuntimeException e) {
                            waiter.complete(e);
                            throw e;
                        }
                        observer.onNext(TableExistsResponse.getDefaultInstance());
                        observer.onCompleted();
                    }
                };
        String name = InProcessServerBuilder.generateName();
        Server waiting = InProcessServerBuilder.forName(name)
                .addService(ServerInterceptors.intercept(duplicate, AgentServer.businessChain(VERSIONS, null, () -> true)))
                .build().start();
        ManagedChannel client = InProcessChannelBuilder.forName(name).build();
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            Future<String> owner = pool.submit(() -> claims.run("t", "op", "f", "base", () -> {
                running.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return "owner";
            }));
            assertTrue(running.await(10, TimeUnit.SECONDS));

            StatusRuntimeException gaveUp = assertThrows(StatusRuntimeException.class, () ->
                    IcebergCatalogServiceGrpc.newBlockingStub(Calls.withClientVersion(client, "1.3.0"))
                            .withDeadlineAfter(200, TimeUnit.MILLISECONDS)
                            .tableExists(TableExistsRequest.getDefaultInstance()));
            assertEquals(Status.Code.DEADLINE_EXCEEDED, gaveUp.getStatus().getCode());

            // Released while the owner still runs.  Which code it sees depends on
            // whether the client's cancel or the server's own deadline lands first.
            AgentException stopped = assertInstanceOf(AgentException.class, waiter.get(10, TimeUnit.SECONDS));
            assertTrue(stopped.code() == AgentException.Code.CANCELLED
                    || stopped.code() == AgentException.Code.DEADLINE_EXCEEDED, stopped.code().name());
            assertFalse(owner.isDone());
            release.countDown();
            assertEquals("owner", owner.get(10, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            pool.shutdownNow();
            client.shutdownNow();
            waiting.shutdownNow();
        }
    }

    @Test
    void grpcCancellationTellsADeadlineFromACancel() throws Exception {
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
        try (Context.CancellableContext timed = Context.current()
                     .withDeadlineAfter(10, TimeUnit.MILLISECONDS, timer);
             Context.CancellableContext cancelled = Context.current().withCancellation()) {
            RequestCancellation deadline = new RequestContextInterceptor.GrpcCancellation(timed);
            CountDownLatch fired = new CountDownLatch(1);
            deadline.addListener(fired::countDown);
            assertTrue(fired.await(10, TimeUnit.SECONDS));
            assertTrue(deadline.isCancelled());
            assertTrue(deadline.isDeadlineExceeded());

            RequestCancellation cancel = new RequestContextInterceptor.GrpcCancellation(cancelled);
            AtomicInteger runs = new AtomicInteger();
            cancel.addListener(runs::incrementAndGet).close();
            assertFalse(cancel.isCancelled());
            cancelled.cancel(null);
            assertTrue(cancel.isCancelled());
            assertFalse(cancel.isDeadlineExceeded());
            assertEquals(0, runs.get(), "a removed listener does not run");
            cancel.addListener(runs::incrementAndGet);
            assertEquals(1, runs.get(), "a listener added after the cancel runs at once");
        } finally {
            timer.shutdownNow();
        }
    }

    /** Collects what reaches log4j. */
    private static final class Capture extends AbstractAppender {
        final List<LogEvent> events = new CopyOnWriteArrayList<>();

        Capture() {
            super("failed-call-capture", null, null, true, Property.EMPTY_ARRAY);
        }

        @Override
        public void append(LogEvent event) {
            events.add(event.toImmutable());
        }

        List<LogEvent> naming(String correlationId) {
            return events.stream()
                    .filter(e -> e.getMessage().getFormattedMessage().contains(correlationId))
                    .toList();
        }
    }

    /*
     * A failed call leaves one line at INFO, under the correlation id its
     * client was given, as the agent's own Rewrite appender passes it on:
     * the RPC and what the client was told, a stack trace only at DEBUG, and
     * no credential of the request -- not even one the failure's message
     * repeats where only the request's scrub scope recognises it.  This
     * holds for a failure the service throws and for one it closes the call
     * with itself.  A call the readiness gate refuses leaves no line.
     */
    @Test
    void aFailedCallLeavesOneScrubbedLineUnderItsCorrelationId() throws Exception {
        String requestSecret = "FAKEREQUESTKEY0007";
        LoggerContext context = (LoggerContext) LogManager.getContext(false);
        Configuration configuration = context.getConfiguration();
        Capture capture = new Capture();
        capture.start();
        configuration.addAppender(capture);
        RewriteAppender scrub = RewriteAppender.createAppender("failed-call-scrub", "true",
                new AppenderRef[] {AppenderRef.createAppenderRef(capture.getName(), null, null)},
                configuration, CredentialScrubbingPolicy.createPolicy(), null);
        scrub.start();
        configuration.getRootLogger().addAppender(scrub, Level.ALL, null);
        String logger = ExceptionInterceptor.class.getName();
        Level before = LogManager.getLogger(logger).getLevel();
        String notReadyName = InProcessServerBuilder.generateName();
        Server notReady = InProcessServerBuilder.forName(notReadyName)
                .addService(ServerInterceptors.intercept(new CatalogManagementGrpcService(),
                        AgentServer.businessChain(VERSIONS, null, () -> false)))
                .build().start();
        ManagedChannel notReadyChannel = InProcessChannelBuilder.forName(notReadyName).build();
        try {
            for (Level level : List.of(Level.INFO, Level.DEBUG)) {
                Configurator.setLevel(logger, level);

                ErrorDetail thrown = Calls.call(Calls.withClientVersion(channel, "1.3.0"),
                        IcebergCatalogServiceGrpc.getLoadTableMethod(), LoadTableRequest.newBuilder()
                                .setTable(org.apache.cloudberry.dlagent.proto.TableIdentifier.newBuilder()
                                        .setName("leaky"))
                                .setStorage(org.apache.cloudberry.dlagent.proto.StorageConfig.newBuilder()
                                        .putCredentials("secret_access_key", requestSecret))
                                .build()).detail();
                assertFalse(thrown.getMessage().contains(requestSecret), thrown.getMessage());
                List<LogEvent> lines = capture.naming(thrown.getCorrelationId());
                assertEquals(1, lines.size(), lines.toString());
                String text = lines.get(0).getMessage().getFormattedMessage();
                assertEquals(Level.INFO, lines.get(0).getLevel(), text);
                assertEquals("call failed; correlation_id=" + thrown.getCorrelationId()
                        + ", method=" + IcebergCatalogServiceGrpc.getLoadTableMethod().getFullMethodName()
                        + ", code=INVALID_ARGUMENT, business_code=BUSINESS_ERROR_INVALID_ARGUMENT"
                        + ", type=AgentException, message=" + thrown.getMessage(), text);
                assertFalse(text.contains(requestSecret), text);
                Throwable stack = lines.get(0).getThrown();
                assertEquals(level == Level.DEBUG, stack != null, "a stack trace only at DEBUG: " + stack);
                if (stack != null) {
                    assertFalse(stack.toString().contains(requestSecret), stack.toString());
                }

                Calls.Outcome closed = Calls.call(Calls.withClientVersion(unimplementedChannel, "1.3.0"),
                        IcebergCatalogServiceGrpc.getCommitFileGroupsMethod());
                ErrorDetail itself = closed.detail();
                lines = capture.naming(itself.getCorrelationId());
                assertEquals(1, lines.size(), lines.toString());
                text = lines.get(0).getMessage().getFormattedMessage();
                assertEquals(Level.INFO, lines.get(0).getLevel(), text);
                assertEquals("call failed; correlation_id=" + itself.getCorrelationId()
                        + ", method=" + IcebergCatalogServiceGrpc.getCommitFileGroupsMethod().getFullMethodName()
                        + ", code=" + closed.status().getCode() + ", business_code=" + itself.getBusinessCode()
                        + ", type=" + itself.getType() + ", message=" + itself.getMessage(), text);
            }

            Configurator.setLevel(logger, Level.INFO);
            Calls.Outcome refused = Calls.call(Calls.withClientVersion(notReadyChannel, "1.3.0"),
                    CatalogManagementServiceGrpc.getListCatalogsMethod());
            assertEquals(Status.Code.UNAVAILABLE, refused.status().getCode());
            assertTrue(capture.naming(refused.detail().getCorrelationId()).isEmpty(), capture.events.toString());
        } finally {
            Configurator.setLevel(logger, before);
            configuration.getRootLogger().removeAppender(scrub.getName());
            scrub.stop();
            capture.stop();
            notReadyChannel.shutdownNow();
            notReady.shutdownNow();
        }
    }
}
