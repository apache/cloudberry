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

import io.grpc.Server;
import io.grpc.Status;
import io.grpc.health.v1.HealthCheckRequest;
import io.grpc.health.v1.HealthCheckResponse.ServingStatus;
import io.grpc.health.v1.HealthGrpc;
import org.apache.cloudberry.dlagent.Main;
import org.apache.cloudberry.dlagent.config.AgentConfig;
import org.apache.cloudberry.dlagent.config.InvalidConfigException;
import org.apache.cloudberry.dlagent.proto.CatalogManagementServiceGrpc;
import org.apache.cloudberry.dlagent.proto.IcebergCatalogServiceGrpc;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/** The real server on a Unix socket: listen, then become ready. */
class AgentServerUdsTest {
    @TempDir Path dir;

    private static AgentServer server(Path socket, String... extra) {
        List<String> args = new ArrayList<>(List.of("--" + AgentConfig.UDS_PATH + "=" + socket));
        args.addAll(List.of(extra));
        return Main.compose(AgentConfig.load(Map.of(), args.toArray(new String[0])), VersionInfo.load());
    }

    private static ServingStatus check(UdsClient client, String service) {
        return HealthGrpc.newBlockingStub(client.channel)
                .check(HealthCheckRequest.newBuilder().setService(service).build()).getStatus();
    }

    @Test
    void healthAndTheReadinessGateAcrossThePhases() throws Exception {
        Path socket = dir.resolve("agent.sock");
        VersionInfo versions = VersionInfo.load();
        AgentServer server = server(socket);
        try {
            server.listen();
            assertTrue(Files.exists(socket));
            assertEquals("rw-rw----", PosixFilePermissions.toString(Files.getPosixFilePermissions(socket)));
            assertFalse(server.hasTcpListener(), "the default listens on no TCP port at all");
            // Every service is registered from the start; the gate, not the registry, holds calls back.
            assertTrue(server.isServiceRegistered(IcebergCatalogServiceGrpc.SERVICE_NAME));
            assertFalse(server.isServiceRegistered(CatalogManagementServiceGrpc.SERVICE_NAME));
            try (UdsClient client = UdsClient.connect(socket)) {
                assertEquals(ServingStatus.NOT_SERVING, check(client, ""));
                assertEquals(ServingStatus.NOT_SERVING, check(client, IcebergCatalogServiceGrpc.SERVICE_NAME));
                Calls.Outcome early = Calls.call(Calls.withClientVersion(client.channel, versions.serverVersion()),
                        IcebergCatalogServiceGrpc.getLoadTableMethod());
                assertEquals(Status.Code.UNAVAILABLE, early.status().getCode());
                assertEquals(AgentServer.NOT_READY_DESCRIPTION, early.status().getDescription());
                assertEquals(versions.serverVersion(), early.metadata(VersionInterceptor.SERVER_VERSION_KEY));

                server.becomeReady();
                assertEquals(ServingStatus.SERVING, check(client, ""));
                assertEquals(ServingStatus.SERVING, check(client, IcebergCatalogServiceGrpc.SERVICE_NAME));
                assertEquals(ServingStatus.NOT_SERVING,
                        check(client, CatalogManagementServiceGrpc.SERVICE_NAME));

                // The health reply carries the versions, for a client to check before anything else.
                Calls.Outcome health = Calls.call(client.channel, HealthGrpc.getCheckMethod(),
                        HealthCheckRequest.getDefaultInstance());
                assertEquals(versions.serverVersion(),
                        health.headers().get(VersionInterceptor.SERVER_VERSION_KEY));
                assertEquals(versions.minClientVersion(),
                        health.headers().get(VersionInterceptor.MIN_CLIENT_VERSION_KEY));

                Calls.Outcome load = Calls.call(Calls.withClientVersion(client.channel, versions.serverVersion()),
                        IcebergCatalogServiceGrpc.getLoadTableMethod());
                assertEquals(Status.Code.UNIMPLEMENTED, load.status().getCode());
                assertTrue(load.status().getDescription()
                        .contains("cloudberry.datalake.v1.IcebergCatalogService/LoadTable"));

                Calls.Outcome old = Calls.call(Calls.withClientVersion(client.channel, "0.1.0"),
                        IcebergCatalogServiceGrpc.getLoadTableMethod());
                assertEquals(Status.Code.FAILED_PRECONDITION, old.status().getCode());
                assertTrue(old.status().getDescription().contains("0.1.0"));
                assertTrue(old.status().getDescription().contains(versions.serverVersion()));
            }
        } finally {
            server.shutdown();
        }
        assertFalse(Files.exists(socket), "the socket file is removed on shutdown");
    }

    @Test
    void catalogManagementIsServedWhenEnabled() throws Exception {
        Path socket = dir.resolve("mgmt.sock");
        AgentServer server = server(socket, "--" + AgentConfig.CATALOG_MANAGEMENT_ENABLED + "=true");
        try {
            server.listen();
            server.becomeReady();
            assertTrue(server.isServiceRegistered(CatalogManagementServiceGrpc.SERVICE_NAME));
            try (UdsClient client = UdsClient.connect(socket)) {
                assertEquals(ServingStatus.SERVING, check(client, CatalogManagementServiceGrpc.SERVICE_NAME));
                Calls.Outcome outcome = Calls.call(
                        Calls.withClientVersion(client.channel, VersionInfo.load().serverVersion()),
                        CatalogManagementServiceGrpc.getListCatalogsMethod());
                assertEquals(Status.Code.UNIMPLEMENTED, outcome.status().getCode());
                assertTrue(outcome.status().getDescription().contains("ListCatalogs"));
            }
        } finally {
            server.shutdown();
        }
    }

    @Test
    void handlerThreadsAreBounded() throws Exception {
        AgentServer server = server(dir.resolve("pool.sock"), "--" + AgentConfig.HANDLER_THREADS + "=3");
        try {
            assertEquals(3, server.executor().getMaximumPoolSize());
            assertTrue(server.executor().allowsCoreThreadTimeOut());
        } finally {
            server.shutdown();
        }
    }

    @Test
    void aFailedListenLeavesNothingToBecomeReady() {
        AgentServer server = server(dir.resolve("no-such-dir/agent.sock"));
        InvalidConfigException e = assertThrows(InvalidConfigException.class, server::listen);
        assertTrue(e.getMessage().contains(AgentConfig.UDS_PATH), e.getMessage());
        assertThrows(IllegalStateException.class, server::becomeReady);
        server.shutdown();
    }

    /* A socket some other process listens on is left alone; once nobody does, it is stale and replaced. */
    @Test
    void staleSocketIsReplacedButALiveOneIsNot() throws Exception {
        Path socket = dir.resolve("live.sock");
        try (ServerSocketChannel live = ServerSocketChannel.open(StandardProtocolFamily.UNIX)) {
            live.bind(UnixDomainSocketAddress.of(socket));
            AgentServer refusedServer = server(socket);
            IllegalStateException refused = assertThrows(IllegalStateException.class, refusedServer::listen);
            assertTrue(refused.getMessage().contains("already listening"), refused.getMessage());
            refusedServer.shutdown();
            assertTrue(Files.exists(socket), "the live socket is left alone");
        }
        assertTrue(Files.exists(socket), "closing a listener leaves its socket file behind");
        AgentServer server = server(socket);
        try {
            server.listen();
            server.becomeReady();
            try (UdsClient client = UdsClient.connect(socket)) {
                assertEquals(ServingStatus.SERVING, check(client, ""));
            }
        } finally {
            server.shutdown();
        }
    }

    /*
     * A live socket the agent may not connect to: the probe fails with
     * "permission denied", not "connection refused", which does not show that
     * nothing listens.  The socket is left alone and the agent does not start.
     */
    @Test
    void aSocketThatCannotBeProbedIsLeftAlone() throws Exception {
        Path socket = dir.resolve("closed.sock");
        try (ServerSocketChannel live = ServerSocketChannel.open(StandardProtocolFamily.UNIX)) {
            live.bind(UnixDomainSocketAddress.of(socket));
            Files.setPosixFilePermissions(socket, PosixFilePermissions.fromString("r-x------"));
            // Whoever ignores permissions, root, connects all the same.
            assumeFalse(answers(socket), "the test runs as a user permissions do not bind");
            AgentServer server = server(socket);
            try {
                IllegalStateException refused = assertThrows(IllegalStateException.class, server::listen);
                assertTrue(refused.getMessage().contains(
                        "cannot tell whether another process is listening on " + socket), refused.getMessage());
                assertTrue(Files.exists(socket), "the socket is left alone");
            } finally {
                server.shutdown();
            }
        }
    }

    private static boolean answers(Path socket) {
        try (SocketChannel probe = SocketChannel.open(StandardProtocolFamily.UNIX)) {
            probe.connect(UnixDomainSocketAddress.of(socket));
            return true;
        } catch (IOException refused) {
            return false;
        }
    }

    /*
     * Two agents started at the same moment on one path.  The one past its
     * checks first holds the path until it stops; the other is refused before
     * it touches the socket, rather than binding over the first one's socket
     * and leaving that agent unreachable.
     */
    @Test
    void anAgentStartingAtTheSameMomentAsAnotherIsRefused() throws Exception {
        Path socket = dir.resolve("race.sock");
        // The first agent is past its checks and has not bound yet.
        NettyTransport first = NettyTransport.create(
                AgentConfig.load(Map.of(), new String[] {"--" + AgentConfig.UDS_PATH + "=" + socket}));
        AgentServer second = server(socket);
        Server bound = null;
        try {
            IllegalStateException refused = assertThrows(IllegalStateException.class, second::listen);
            assertTrue(refused.getMessage().contains(socket + ".lock"), refused.getMessage());
            second.shutdown();
            bound = first.builder().build().start();
            assertTrue(answers(socket), "the first agent's socket answers");
        } finally {
            second.shutdown();
            if (bound != null) {
                bound.shutdownNow().awaitTermination();
            }
            first.close();
        }
        assertFalse(Files.exists(socket), "the first agent removes its socket when it stops");
    }

    /*
     * The first agent's socket is gone -- removed by hand, or by an agent that
     * took it for stale -- while the agent still runs.  Another agent is
     * refused rather than binding the path, which would leave the first
     * unreachable and let the first one's stop remove the new socket.  Once
     * the first has stopped the path is free again, and the lock file stays.
     */
    @Test
    void anAgentIsRefusedWhileAnotherRunsEvenWithoutItsSocket() throws Exception {
        Path socket = dir.resolve("replaced.sock");
        AgentServer first = server(socket);
        AgentServer second = server(socket);
        try {
            first.listen();
            Files.delete(socket);
            IllegalStateException refused = assertThrows(IllegalStateException.class, second::listen);
            assertTrue(refused.getMessage().contains(socket + ".lock"), refused.getMessage());
            assertFalse(Files.exists(socket), "the refused agent binds nothing");
        } finally {
            second.shutdown();
            first.shutdown();
        }
        AgentServer third = server(socket);
        try {
            third.listen();
            third.becomeReady();
            try (UdsClient client = UdsClient.connect(socket)) {
                assertEquals(ServingStatus.SERVING, check(client, ""));
            }
        } finally {
            third.shutdown();
        }
        assertFalse(Files.exists(socket), "the socket is removed on shutdown");
        Path lock = dir.resolve("replaced.sock.lock");
        assertTrue(Files.isRegularFile(lock), "the lock file stays behind");
        assertEquals("rw-------", PosixFilePermissions.toString(Files.getPosixFilePermissions(lock)));
    }

    /*
     * The socket's lock is taken before the metrics port is bound, so a
     * second agent with the same settings is told the socket is taken, not
     * that the metrics port is in use.
     */
    @Test
    void aSecondAgentWithMetricsIsToldTheSocketIsTaken() throws Exception {
        Path socket = dir.resolve("metrics.sock");
        AgentServer first = null;
        String[] metrics = null;
        for (int attempt = 1; first == null; attempt++) {
            int port;
            try (java.net.ServerSocket probe = new java.net.ServerSocket(0)) {
                port = probe.getLocalPort();
            }
            metrics = new String[] {"--" + AgentConfig.METRICS_ENABLED + "=true",
                    "--" + AgentConfig.METRICS_PORT + "=" + port};
            AgentServer candidate = server(socket, metrics);
            try {
                candidate.listen();
                first = candidate;
            } catch (IOException taken) {
                // Another process took the port first; try another.
                candidate.shutdown();
                if (attempt == 3) {
                    throw taken;
                }
            }
        }
        AgentServer second = server(socket, metrics);
        try {
            IllegalStateException refused = assertThrows(IllegalStateException.class, second::listen);
            assertTrue(refused.getMessage().contains("another agent is using " + socket), refused.getMessage());
        } finally {
            second.shutdown();
            first.shutdown();
        }
    }

    @Test
    void aLockPathThatIsNotARegularFileIsRefused() throws Exception {
        Path socket = dir.resolve("dirlock.sock");
        Files.createDirectory(dir.resolve("dirlock.sock.lock"));
        AgentServer server = server(socket);
        try {
            IllegalStateException refused = assertThrows(IllegalStateException.class, server::listen);
            assertTrue(refused.getMessage().contains("not a regular file"), refused.getMessage());
            assertFalse(Files.exists(socket));
        } finally {
            server.shutdown();
        }
    }

    @Test
    void customSocketPermissionsAreApplied() throws Exception {
        Path socket = dir.resolve("perm.sock");
        AgentServer server = server(socket, "--" + AgentConfig.UDS_PERMISSIONS + "=rw-------");
        try {
            server.listen();
            assertEquals("rw-------", PosixFilePermissions.toString(Files.getPosixFilePermissions(socket)));
        } finally {
            server.shutdown();
        }
    }
}
