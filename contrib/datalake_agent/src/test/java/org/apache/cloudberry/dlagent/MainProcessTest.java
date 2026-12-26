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

import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.health.v1.HealthCheckRequest;
import io.grpc.health.v1.HealthCheckResponse.ServingStatus;
import io.grpc.health.v1.HealthGrpc;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.MetadataUtils;
import org.apache.cloudberry.dlagent.config.AgentConfig;
import org.apache.cloudberry.dlagent.grpc.AgentServer;
import org.apache.cloudberry.dlagent.grpc.RequestContextInterceptor;
import org.apache.cloudberry.dlagent.grpc.UdsClient;
import org.apache.cloudberry.dlagent.grpc.VersionInfo;
import org.apache.cloudberry.dlagent.proto.CreateTableRequest;
import org.apache.cloudberry.dlagent.proto.ErrorDetail;
import org.apache.cloudberry.dlagent.proto.Header;
import org.apache.cloudberry.dlagent.proto.IcebergCatalogServiceGrpc;
import org.apache.cloudberry.dlagent.proto.StorageConfig;
import org.apache.cloudberry.dlagent.proto.TableIdentifier;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/**
 * The agent as it is run: its own JVM, started from Main with arguments,
 * logging into the directory it is given through the shipped
 * log4j2-dlagent.xml.
 */
class MainProcessTest {
    /*
     * Acceptance for #2011: cold start to SERVING under 1.5 s in CI.  A
     * developer machine busy with other builds can be slower than a CI
     * runner; -Ddlagent.test.serving-budget-ms raises the budget there.
     */
    private static final long SERVING_BUDGET_MS =
            Long.getLong("dlagent.test.serving-budget-ms", 1500);

    @TempDir Path dir;

    /*
     * The first gRPC call in a JVM loads Netty's native transport and most of
     * gRPC, which takes most of a second.  One full call here, against an
     * agent in this JVM, so that the cold start measured below is the
     * agent's own and not this test's.
     */
    @BeforeAll
    static void warmUpClient(@TempDir Path scratch) throws Exception {
        Path socket = scratch.resolve("warm.sock");
        AgentServer local = Main.compose(
                AgentConfig.load(Map.of(), "--" + AgentConfig.UDS_PATH + "=" + socket), VersionInfo.load());
        try (UdsClient client = UdsClient.connect(socket)) {
            local.listen();
            HealthGrpc.newBlockingStub(client.channel).check(HealthCheckRequest.getDefaultInstance());
        } finally {
            local.shutdown();
        }
    }

    /** A launched agent: its process, its socket, where it logs, and what it printed. */
    private record Agent(Process process, Path socket, Path logDirectory, Path consoleFile) {
        /** Every dlagent-*.log in the log directory, in name order. */
        String log() throws IOException {
            if (!Files.isDirectory(logDirectory)) {
                return "";
            }
            StringBuilder text = new StringBuilder();
            try (Stream<Path> files = Files.list(logDirectory)) {
                for (Path file : files.sorted().collect(Collectors.toList())) {
                    text.append(Files.readString(file));
                }
            }
            return text.toString();
        }

        List<String> logFileNames() throws IOException {
            try (Stream<Path> files = Files.list(logDirectory)) {
                return files.map(f -> f.getFileName().toString()).sorted().collect(Collectors.toList());
            }
        }

        String console() throws IOException {
            return Files.readString(consoleFile);
        }
    }

    /**
     * Starts Main in a JVM of its own on dir/NAME.sock, with the given
     * arguments after that.  The environment has no COORDINATOR_DATA_DIRECTORY
     * unless env sets one; logDirectory is where the test reads the log.
     */
    private Agent start(String name, Path logDirectory, Map<String, String> env, List<String> args)
            throws Exception {
        Path socket = dir.resolve(name + ".sock");
        Path console = dir.resolve(name + ".console");
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.add("-cp");
        command.add(System.getProperty("java.class.path"));
        command.add(Main.class.getName());
        command.add("--" + AgentConfig.UDS_PATH + "=" + socket);
        command.addAll(args);
        ProcessBuilder builder = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(console.toFile());
        builder.environment().remove("COORDINATOR_DATA_DIRECTORY");
        builder.environment().putAll(env);
        return new Agent(builder.start(), socket, logDirectory, console);
    }

    /** As whoever starts the agent does: with --logging.file.path, here dir/NAME-log. */
    private Agent launch(String name, String... args) throws Exception {
        Path logDirectory = dir.resolve(name + "-log");
        List<String> all = new ArrayList<>();
        all.add("--" + AgentConfig.LOG_PATH + "=" + logDirectory);
        all.addAll(List.of(args));
        return start(name, logDirectory, Map.of(), all);
    }

    /** Polls health on the socket until SERVING; returns the milliseconds from launch. */
    private static long awaitServing(Agent agent, long launchedAt) throws Exception {
        long deadline = launchedAt + TimeUnit.SECONDS.toNanos(20);
        UdsClient client = null;
        try {
            while (System.nanoTime() < deadline) {
                if (!agent.process().isAlive()) {
                    throw new AssertionError("the agent exited with " + agent.process().exitValue()
                            + "; console:\n" + agent.console());
                }
                if (client == null && Files.exists(agent.socket())) {
                    client = UdsClient.connect(agent.socket());
                }
                if (client != null) {
                    try {
                        ServingStatus status = HealthGrpc.newBlockingStub(client.channel)
                                .withDeadlineAfter(500, TimeUnit.MILLISECONDS)
                                .check(HealthCheckRequest.getDefaultInstance()).getStatus();
                        if (status == ServingStatus.SERVING) {
                            return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - launchedAt);
                        }
                    } catch (StatusRuntimeException notYet) {
                        // Bound but not yet accepting, or NOT_SERVING; poll again.
                    }
                }
                Thread.sleep(5);
            }
            throw new AssertionError("the agent did not reach SERVING");
        } finally {
            if (client != null) {
                client.close();
            }
        }
    }

    private static void stop(Agent agent) throws Exception {
        agent.process().destroy();
        if (!agent.process().waitFor(10, TimeUnit.SECONDS)) {
            agent.process().destroyForcibly();
        }
    }

    private static int exitStatus(Agent agent) throws Exception {
        assertTrue(agent.process().waitFor(20, TimeUnit.SECONDS), "the agent is still running");
        return agent.process().exitValue();
    }

    @Test
    void coldStartReachesServingWithinBudgetAndLogsIntoTheDirectoryItIsGiven() throws Exception {
        long launchedAt = System.nanoTime();
        Agent agent = launch("cold");
        try {
            long ms = awaitServing(agent, launchedAt);
            System.out.println("[MainProcessTest] cold start to SERVING: " + ms + " ms");
            assertTrue(ms < SERVING_BUDGET_MS, "cold start to SERVING took " + ms + " ms; agent log:\n"
                    + agent.log());
        } finally {
            stop(agent);
        }
        assertTrue(agent.log().contains("SERVING"), agent.log());
        List<String> names = agent.logFileNames();
        assertEquals(1, names.size(), names.toString());
        assertTrue(names.get(0).matches("dlagent-\\d{4}-\\d{2}-\\d{2}\\.log"), names.toString());
        assertFalse(agent.console().contains("SERVING"), "the log goes to the file, not the console");
        assertFalse(Files.exists(agent.socket()), "the socket is removed when the agent stops");
    }

    @Test
    void theDataDirectoryIsTheDefaultLogDirectory() throws Exception {
        Path data = dir.resolve("data");
        Agent agent = start("data", data.resolve("log"),
                Map.of("COORDINATOR_DATA_DIRECTORY", data.toString()), List.of());
        try {
            awaitServing(agent, System.nanoTime());
        } finally {
            stop(agent);
        }
        assertTrue(agent.log().contains("SERVING"), agent.log() + agent.console());
    }

    /**
     * What goes wrong while the agent stops still reaches the log, because
     * the agent stops Log4j only after it has stopped itself.  Here the
     * socket cannot be removed: its directory is read-only by then.
     */
    @Test
    void aSocketThatCannotBeRemovedAtStopIsLogged() throws Exception {
        Agent agent = launch("stuck");
        try {
            awaitServing(agent, System.nanoTime());
            Files.setPosixFilePermissions(dir, PosixFilePermissions.fromString("r-x------"));
            // Whoever ignores permissions, root, removes the socket all the same.
            assumeFalse(Files.isWritable(dir), "the test runs as a user permissions do not bind");
            stop(agent);
        } finally {
            Files.setPosixFilePermissions(dir, PosixFilePermissions.fromString("rwx------"));
            stop(agent);
        }
        assertTrue(agent.log().contains("could not remove the socket " + agent.socket()),
                agent.log() + agent.console());
    }

    @Test
    void withoutALogDirectoryItRefusesToStart() throws Exception {
        Agent agent = start("nolog", dir.resolve("nolog-log"), Map.of(), List.of());
        assertEquals(1, exitStatus(agent));
        assertTrue(agent.console().contains("no log directory"), agent.console());
        assertFalse(Files.exists(agent.socket()));
    }

    /* Otherwise it would serve with every log line failing to be written. */
    @Test
    void aLogDirectoryThatIsARegularFileRefusesToStart() throws Exception {
        Path file = Files.createFile(dir.resolve("file-log"));
        Agent agent = start("filelog", file, Map.of(), List.of("--" + AgentConfig.LOG_PATH + "=" + file));
        try {
            assertEquals(1, exitStatus(agent));
        } finally {
            stop(agent);
        }
        assertTrue(agent.console().contains("datalake agent: the log directory " + file + " is not a directory"),
                agent.console());
        assertFalse(Files.exists(agent.socket()));
    }

    @Test
    void fakeKeysInRequestNeverReachTheDebugLog() throws Exception {
        String inHeader = "FAKEHEADERKEY0001";
        String inStorage = "FAKESTORAGESECRET0002";
        String inProperties = "FAKEPROPERTYSECRET0003";
        String inSecret = "FAKECLIENTSECRET0004";
        // In options by mistake, and with characters the log's text format escapes.
        String misplaced = "FAKEMISPLACED\"0005\\";
        Agent agent = launch("debug", "--" + AgentConfig.LOG_LEVEL + "=debug");
        try {
            awaitServing(agent, System.nanoTime());
            CreateTableRequest request = CreateTableRequest.newBuilder()
                    .addHeaders(Header.newBuilder().setKey("access_key_id").addValues(inHeader))
                    .setTable(TableIdentifier.newBuilder().addNamespace("ns").setName("t"))
                    .setStorage(StorageConfig.newBuilder()
                            .putOptions("endpoint", "http://minio:9000")
                            .putOptions("secret_access_key", misplaced)
                            .putCredentials("secret_access_key", inStorage)
                            .putCredentials("client_id", "agent")
                            .putCredentials("client_secret", inSecret))
                    .putTableProperties("s3.secret-access-key", inProperties)
                    .build();
            Metadata version = new Metadata();
            version.put(RequestContextInterceptor.CLIENT_VERSION_KEY, VersionInfo.load().serverVersion());
            try (UdsClient client = UdsClient.connect(agent.socket())) {
                StatusRuntimeException e = assertThrows(StatusRuntimeException.class, () ->
                        IcebergCatalogServiceGrpc.newBlockingStub(client.channel)
                                .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(version))
                                .createTable(request));
                // A key in a header is refused; the request is dumped first all the same.
                assertEquals(Status.Code.INVALID_ARGUMENT, e.getStatus().getCode());
                assertTrue(e.getStatus().getDescription().contains("StorageConfig.credentials"),
                        e.getStatus().getDescription());
            }
        } finally {
            stop(agent);
        }
        String output = agent.log() + agent.console();
        // The request was logged at DEBUG, so the assertions below are not vacuous.
        assertTrue(output.contains("DEBUG"), output);
        assertTrue(output.contains("call request: cloudberry.datalake.v1.IcebergCatalogService/CreateTable"),
                output);
        assertTrue(output.contains("[REDACTED]"), output);
        assertTrue(output.contains("http://minio:9000"), "non-secret options stay readable");
        for (String secret : List.of(inHeader, inStorage, inProperties, inSecret)) {
            assertFalse(output.contains(secret), secret + " leaked:\n" + output);
            String hex = HexFormat.of().formatHex(secret.getBytes(StandardCharsets.UTF_8));
            assertFalse(output.contains(hex), secret + " leaked as hex:\n" + output);
        }
        assertFalse(output.contains("FAKEMISPLACED"), "the credential in options leaked:\n" + output);
    }

    /*
     * At the default level, a failed call leaves one line at INFO under the
     * correlation id its client was given -- what an operator searches the
     * log for when a user reports the id -- with what the client was told,
     * no stack trace, and none of the credentials the request carried.
     */
    @Test
    void aFailedCallIsLoggedAtInfoUnderTheCorrelationIdItsClientGot() throws Exception {
        String inStorage = "FAKESTORAGESECRET0006";
        Agent agent = launch("info");
        ErrorDetail detail;
        try {
            awaitServing(agent, System.nanoTime());
            CreateTableRequest request = CreateTableRequest.newBuilder()
                    .setTable(TableIdentifier.newBuilder().addNamespace("ns").setName("t"))
                    .setStorage(StorageConfig.newBuilder()
                            .putOptions("endpoint", "http://minio:9000")
                            .putCredentials("secret_access_key", inStorage))
                    .build();
            Metadata version = new Metadata();
            version.put(RequestContextInterceptor.CLIENT_VERSION_KEY, VersionInfo.load().serverVersion());
            try (UdsClient client = UdsClient.connect(agent.socket())) {
                StatusRuntimeException e = assertThrows(StatusRuntimeException.class, () ->
                        IcebergCatalogServiceGrpc.newBlockingStub(client.channel)
                                .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(version))
                                .createTable(request));
                detail = StatusProto.fromThrowable(e).getDetails(0).unpack(ErrorDetail.class);
            }
        } finally {
            stop(agent);
        }
        String log = agent.log();
        String id = detail.getCorrelationId();
        List<String> lines = log.lines().filter(line -> line.contains(id)).collect(Collectors.toList());
        assertEquals(1, lines.size(), log);
        String line = lines.get(0);
        assertTrue(line.contains(" INFO "), line);
        assertTrue(line.endsWith(" : call failed; correlation_id=" + id
                + ", method=cloudberry.datalake.v1.IcebergCatalogService/CreateTable, code=" + detail.getCode()
                + ", business_code=" + detail.getBusinessCode() + ", type=" + detail.getType()
                + ", message=" + detail.getMessage()), line);
        // Up to the next record: nothing, so no stack trace.
        String rest = log.substring(log.indexOf(line) + line.length());
        Matcher next = Pattern.compile("\\R\\d{4}-\\d{2}-\\d{2} ").matcher(rest);
        String after = next.find() ? rest.substring(0, next.start()) : rest;
        assertTrue(after.isBlank(), line + after);
        assertFalse(log.contains(" DEBUG "), "a DEBUG line at the default level:\n" + log);
        String output = log + agent.console();
        assertFalse(output.contains(inStorage), inStorage + " leaked:\n" + output);
        String hex = HexFormat.of().formatHex(inStorage.getBytes(StandardCharsets.UTF_8));
        assertFalse(output.contains(hex), inStorage + " leaked as hex:\n" + output);
    }

    /*
     * An argument names no setting the agent has: the agent refuses to start
     * and names the argument, and its value -- here a credential passed by
     * mistake -- is never written.
     */
    @Test
    void anUnknownArgumentIsRefusedAndNeverLogged() throws Exception {
        String inArgument = "FAKECONFIGKEY0005";
        Agent agent = launch("unknown", "--" + AgentConfig.LOG_LEVEL + "=debug",
                "--dlagent.storage.secret_access_key=" + inArgument);
        try {
            assertEquals(1, exitStatus(agent));
        } finally {
            stop(agent);
        }
        String output = agent.log() + agent.console();
        assertTrue(output.contains("unknown setting --dlagent.storage.secret_access_key"), output);
        assertFalse(output.contains(inArgument), output);
        assertFalse(Files.exists(agent.socket()), "nothing is bound");
    }

    @Test
    void tcpWithoutTlsRefusesToStart() throws Exception {
        Agent agent = launch("tcp", "--" + AgentConfig.TRANSPORT_MODE + "=tcp");
        assertEquals(1, exitStatus(agent));
        assertTrue(agent.log().contains("TCP transport requires TLS"), agent.log() + agent.console());
    }

    /*
     * The socket's lock is the operating system's, so it holds across
     * processes: while an agent runs, another one on its path is refused even
     * when the first one's socket has been removed, and the lock goes away
     * with the process that held it.
     */
    @Test
    void anotherAgentOnTheSamePathIsRefusedWhileTheFirstRuns() throws Exception {
        Agent first = launch("shared");
        AgentServer second = Main.compose(
                AgentConfig.load(Map.of(), "--" + AgentConfig.UDS_PATH + "=" + first.socket()), VersionInfo.load());
        try {
            awaitServing(first, System.nanoTime());
            Files.delete(first.socket());
            IllegalStateException refused = assertThrows(IllegalStateException.class, second::listen);
            assertTrue(refused.getMessage().contains(first.socket() + ".lock"), refused.getMessage());
            assertFalse(Files.exists(first.socket()), "the refused agent binds nothing");
        } finally {
            second.shutdown();
            stop(first);
        }
        AgentServer next = Main.compose(
                AgentConfig.load(Map.of(), "--" + AgentConfig.UDS_PATH + "=" + first.socket()), VersionInfo.load());
        try {
            next.listen();
            assertTrue(Files.exists(first.socket()));
        } finally {
            next.shutdown();
        }
    }

    /* Killed outright, an agent leaves its socket and its lock file; the next one starts all the same. */
    @Test
    void anAgentKilledOutrightIsFollowedByTheNext() throws Exception {
        Agent killed = launch("killed");
        awaitServing(killed, System.nanoTime());
        killed.process().destroyForcibly();
        assertTrue(killed.process().waitFor(10, TimeUnit.SECONDS));
        assertTrue(Files.exists(killed.socket()), "a killed agent leaves its socket");
        assertTrue(Files.exists(Path.of(killed.socket() + ".lock")), "and its lock file");
        Agent next = start("killed-next", dir.resolve("killed-next-log"), Map.of(),
                List.of("--" + AgentConfig.LOG_PATH + "=" + dir.resolve("killed-next-log"),
                        "--" + AgentConfig.UDS_PATH + "=" + killed.socket()));
        try {
            awaitServing(new Agent(next.process(), killed.socket(), next.logDirectory(), next.consoleFile()),
                    System.nanoTime());
        } finally {
            stop(next);
        }
    }

    /* The test JVM starts the agent, so any other pid is not the agent's parent. */
    @Test
    void aParentPidThatIsNotItsParentIsRefused() throws Exception {
        long notTheParent = ProcessHandle.current().parent().orElseThrow().pid();
        Agent agent = launch("stranger", "--" + AgentConfig.PARENT_PID + "=" + notTheParent);
        assertEquals(1, exitStatus(agent));
        String log = agent.log();
        assertTrue(log.contains("refusing to start: --parent.pid=" + notTheParent
                + " is not the agent's parent process, " + ProcessHandle.current().pid()), log);
        assertFalse(Files.exists(agent.socket()), "nothing is bound");
    }

    /*
     * A shell starts the agent and passes its own pid, as the proxy will;
     * once the shell is killed, the agent is handed to another parent and
     * exits on its next poll.  Its exit shows in its log and in its socket
     * being removed: an init that does not reap orphans, as in many
     * containers, would leave the process itself behind as a zombie.
     */
    @Test
    void itExitsOnceItsParentIsGone() throws Exception {
        Path socket = dir.resolve("orphan.sock");
        Path logDirectory = dir.resolve("orphan-log");
        Path console = dir.resolve("orphan.console");
        List<String> command = new ArrayList<>(List.of("/bin/sh", "-c", "\"$0\" \"$@\" --parent.pid=$$ & wait",
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"), Main.class.getName(),
                "--" + AgentConfig.UDS_PATH + "=" + socket,
                "--" + AgentConfig.LOG_PATH + "=" + logDirectory));
        ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true)
                .redirectOutput(console.toFile());
        builder.environment().remove("COORDINATOR_DATA_DIRECTORY");
        Process shell = builder.start();
        Agent agent = new Agent(shell, socket, logDirectory, console);
        ProcessHandle jvm = null;
        try {
            awaitServing(agent, System.nanoTime());
            jvm = shell.toHandle().children().findFirst().orElseThrow();
            shell.destroyForcibly();
            assertTrue(shell.waitFor(10, TimeUnit.SECONDS));
            String gone = "exiting: parent process " + shell.pid() + " is gone";
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!(agent.log().contains(gone) && !Files.exists(socket)) && System.nanoTime() < deadline) {
                Thread.sleep(50);
            }
        } finally {
            if (jvm != null && jvm.isAlive()) {
                jvm.destroyForcibly();
            }
            shell.destroyForcibly();
        }
        String log = agent.log();
        assertTrue(log.contains("exiting: parent process " + shell.pid() + " is gone"), log);
        assertFalse(Files.exists(socket), "the socket is removed on the way out");
    }
}
