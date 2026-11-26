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
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.health.v1.HealthCheckRequest;
import io.grpc.health.v1.HealthCheckResponse.ServingStatus;
import io.grpc.health.v1.HealthGrpc;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import io.grpc.testing.TlsTesting;
import org.apache.cloudberry.dlagent.Main;
import org.apache.cloudberry.dlagent.config.AgentConfig;
import org.apache.cloudberry.dlagent.config.InvalidConfigException;
import org.apache.cloudberry.dlagent.proto.BusinessErrorCode;
import org.apache.cloudberry.dlagent.proto.IcebergCatalogServiceGrpc;
import org.apache.cloudberry.dlagent.security.BearerTokenInterceptor;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TCP: only with TLS, and only with a bearer token from a 0600 file.  Uses
 * gRPC's test certificates, issued for *.test.google.fr.
 */
class AgentServerTcpTest {
    private static final String CURRENT = "current-token-0123456789";
    private static final String PREVIOUS = "previous-token-9876543210";

    @TempDir Path dir;

    private Path copy(String resource) throws Exception {
        Path target = dir.resolve(resource);
        try (InputStream in = TlsTesting.loadCert(resource)) {
            Files.copy(in, target, StandardCopyOption.REPLACE_EXISTING);
        }
        if (resource.endsWith(".key")) {
            // A private key the group or others can read is refused.
            Files.setPosixFilePermissions(target, PosixFilePermissions.fromString("rw-------"));
        }
        return target;
    }

    private Path tokenFile(String mode, String... lines) throws Exception {
        Path file = dir.resolve("token");
        Files.writeString(file, String.join("\n", lines) + "\n");
        Files.setPosixFilePermissions(file, PosixFilePermissions.fromString(mode));
        return file;
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private AgentConfig tcp(int port, Path cert, Path key, Path token) {
        List<String> args = new ArrayList<>(List.of(
                "--" + AgentConfig.TRANSPORT_MODE + "=tcp",
                "--" + AgentConfig.GRPC_PORT + "=" + port));
        if (cert != null) {
            args.add("--" + AgentConfig.TLS_CERT_CHAIN + "=" + cert);
        }
        if (key != null) {
            args.add("--" + AgentConfig.TLS_PRIVATE_KEY + "=" + key);
        }
        if (token != null) {
            args.add("--" + AgentConfig.BEARER_TOKEN_FILE + "=" + token);
        }
        return AgentConfig.load(Map.of(), args.toArray(new String[0]));
    }

    private static AgentServer server(AgentConfig config) {
        return Main.compose(config, VersionInfo.load());
    }

    private record Listening(AgentServer server, int port) { }

    /*
     * Listens on a port found free.  Another process may take that port
     * before the agent binds it, so a failed bind is tried again on another.
     */
    private Listening listening(Path token) throws Exception {
        for (int attempt = 1; ; attempt++) {
            int port = freePort();
            AgentServer server = server(tcp(port, copy("server1.pem"), copy("server1.key"), token));
            try {
                server.listen();
                return new Listening(server, port);
            } catch (IOException e) {
                server.shutdown();
                if (attempt == 3) {
                    throw e;
                }
            }
        }
    }

    private ManagedChannel tlsChannel(int port) throws Exception {
        try (InputStream ca = TlsTesting.loadCert("ca.pem")) {
            return NettyChannelBuilder.forAddress("127.0.0.1", port)
                    .overrideAuthority("foo.test.google.fr")
                    .sslContext(GrpcSslContexts.forClient().trustManager(ca).build())
                    .build();
        }
    }

    private static Channel bearer(Channel channel, String token) {
        Metadata extra = new Metadata();
        extra.put(BearerTokenInterceptor.AUTHORIZATION, "Bearer " + token);
        extra.put(RequestContextInterceptor.CLIENT_VERSION_KEY, VersionInfo.load().serverVersion());
        return Calls.withMetadata(channel, extra);
    }

    @Test
    void tcpWithoutTlsRefusesToStart() throws Exception {
        Path token = tokenFile("rw-------", CURRENT);
        InvalidConfigException noTls = assertThrows(InvalidConfigException.class,
                () -> tcp(freePort(), null, null, token));
        assertTrue(noTls.getMessage().contains("requires TLS"), noTls.getMessage());

        Path cert = copy("server1.pem");
        InvalidConfigException noKey = assertThrows(InvalidConfigException.class,
                () -> tcp(freePort(), cert, null, token));
        assertTrue(noKey.getMessage().contains("requires TLS"), noKey.getMessage());
    }

    @Test
    void tcpWithoutTokenFileRefusesToStart() throws Exception {
        InvalidConfigException e = assertThrows(InvalidConfigException.class,
                () -> tcp(freePort(), copy("server1.pem"), copy("server1.key"), null));
        assertTrue(e.getMessage().contains("bearer token"), e.getMessage());
    }

    @Test
    void tokenFileReadableByOthersRefusesToStart() throws Exception {
        AgentConfig config = tcp(freePort(), copy("server1.pem"), copy("server1.key"),
                tokenFile("rw-r--r--", CURRENT));
        AgentServer server = server(config);
        try {
            InvalidConfigException e = assertThrows(InvalidConfigException.class, server::listen);
            assertTrue(e.getMessage().contains("0600"), e.getMessage());
        } finally {
            server.shutdown();
        }
    }

    @Test
    void tlsWithTokensAuthenticatesAndRefusesTheRest() throws Exception {
        Path token = tokenFile("rw-------", CURRENT, PREVIOUS);
        Listening listening = listening(token);
        AgentServer server = listening.server();
        int port = listening.port();
        ManagedChannel channel = null;
        try {
            server.becomeReady();
            assertTrue(server.hasTcpListener());
            channel = tlsChannel(port);

            // Both the current token and the one in its rotation grace are accepted.
            for (String accepted : new String[] {CURRENT, PREVIOUS}) {
                assertEquals(ServingStatus.SERVING, HealthGrpc.newBlockingStub(bearer(channel, accepted))
                        .check(HealthCheckRequest.getDefaultInstance()).getStatus());
                Calls.Outcome business = Calls.call(bearer(channel, accepted),
                        IcebergCatalogServiceGrpc.getTableExistsMethod());
                assertEquals(Status.Code.UNIMPLEMENTED, business.status().getCode());
            }

            Calls.Outcome bad = Calls.call(bearer(channel, "not-the-token"),
                    IcebergCatalogServiceGrpc.getTableExistsMethod());
            assertEquals(Status.Code.UNAUTHENTICATED, bad.status().getCode());
            assertEquals(BusinessErrorCode.BUSINESS_ERROR_UNAUTHENTICATED, bad.detail().getBusinessCode());
            assertEquals(VersionInfo.load().serverVersion(),
                    bad.metadata(VersionInterceptor.SERVER_VERSION_KEY));

            Calls.Outcome none = Calls.call(channel, HealthGrpc.getCheckMethod(),
                    HealthCheckRequest.getDefaultInstance());
            assertEquals(Status.Code.UNAUTHENTICATED, none.status().getCode());

            // Rotation: once the previous token is dropped from the file, it stops working.
            Files.writeString(token, CURRENT + "\n");
            Files.setLastModifiedTime(token, java.nio.file.attribute.FileTime.fromMillis(
                    System.currentTimeMillis() + 5_000));
            Calls.Outcome retired = Calls.call(bearer(channel, PREVIOUS),
                    IcebergCatalogServiceGrpc.getTableExistsMethod());
            assertEquals(Status.Code.UNAUTHENTICATED, retired.status().getCode());
        } finally {
            if (channel != null) {
                channel.shutdownNow();
            }
            server.shutdown();
        }
    }

    /** Collects what the bearer token interceptor logs. */
    private static final class Capture extends AbstractAppender {
        final List<LogEvent> events = new CopyOnWriteArrayList<>();

        Capture() {
            super("token-refusal-capture", null, null, true, Property.EMPTY_ARRAY);
        }

        @Override
        public void append(LogEvent event) {
            events.add(event.toImmutable());
        }
    }

    /*
     * A token file that goes bad after startup -- here its mode loosened --
     * refuses the call with UNAVAILABLE, and the ERROR line the agent logs
     * names the correlation id the client was given, so the id a client
     * reports finds it.
     */
    @Test
    void anUnreadableTokenFileIsLoggedUnderTheCallsCorrelationId() throws Exception {
        Path token = tokenFile("rw-------", CURRENT);
        Listening listening = listening(token);
        AgentServer server = listening.server();
        int port = listening.port();
        Logger logger = (Logger) LogManager.getLogger(BearerTokenInterceptor.class);
        Capture capture = new Capture();
        capture.start();
        logger.addAppender(capture);
        ManagedChannel channel = null;
        try {
            server.becomeReady();
            channel = tlsChannel(port);
            assertEquals(Status.Code.UNIMPLEMENTED, Calls.call(bearer(channel, CURRENT),
                    IcebergCatalogServiceGrpc.getTableExistsMethod()).status().getCode());

            Files.setPosixFilePermissions(token, PosixFilePermissions.fromString("rw-r--r--"));
            Calls.Outcome refused = Calls.call(bearer(channel, CURRENT),
                    IcebergCatalogServiceGrpc.getTableExistsMethod());
            assertEquals(Status.Code.UNAVAILABLE, refused.status().getCode());
            String id = refused.detail().getCorrelationId();
            assertFalse(id.isEmpty());
            List<LogEvent> lines = capture.events.stream()
                    .filter(e -> e.getMessage().getFormattedMessage().contains(id))
                    .toList();
            assertEquals(1, lines.size(), capture.events.toString());
            assertEquals(Level.ERROR, lines.get(0).getLevel());
            assertEquals("refusing calls: bearer token file must have mode 0600: " + token
                    + " (correlation_id=" + id + ", method="
                    + IcebergCatalogServiceGrpc.getTableExistsMethod().getFullMethodName() + ")",
                    lines.get(0).getMessage().getFormattedMessage());
        } finally {
            logger.removeAppender(capture);
            capture.stop();
            if (channel != null) {
                channel.shutdownNow();
            }
            server.shutdown();
        }
    }

    @Test
    void plaintextClientCannotTalkToTheTlsListener() throws Exception {
        Listening listening = listening(tokenFile("rw-------", CURRENT));
        AgentServer server = listening.server();
        int port = listening.port();
        ManagedChannel plain = null;
        try {
            server.becomeReady();
            plain = NettyChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();
            Calls.Outcome outcome = Calls.call(bearer(plain, CURRENT), HealthGrpc.getCheckMethod(),
                    HealthCheckRequest.getDefaultInstance());
            assertEquals(Status.Code.UNAVAILABLE, outcome.status().getCode(), outcome.status().toString());
        } finally {
            if (plain != null) {
                plain.shutdownNow();
            }
            server.shutdown();
        }
    }
}
