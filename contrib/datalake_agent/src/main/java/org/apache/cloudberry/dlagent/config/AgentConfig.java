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
package org.apache.cloudberry.dlagent.config;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.EnumSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The agent's process settings, typed and checked once at startup.
 *
 * {@link DlConfig} merges them from the packaged application.properties, the
 * environment and the arguments; this class gives each its type and refuses a
 * combination the agent must not run with.  Every key the agent reads is
 * named once, below.
 *
 * It holds how the process listens and what it serves -- never anything about
 * a table, a catalog or a storage account.  Those arrive in each request, so
 * the agent keeps no per-table state and needs no restart when a foreign
 * server's options change.
 */
public final class AgentConfig {
    public enum TransportMode { UDS, TCP }

    /** The packaged settings, on the class path. */
    public static final String PROPERTIES_RESOURCE = "/application.properties";

    /* Logging.  Main reads these before anything else, to set Log4j up. */
    public static final String LOG_PATH = "logging.file.path";
    public static final String LOGGING_CONFIG = "logging.config";
    public static final String LOG_LEVEL = "dlagent.log.level";

    /* The process that started the agent; the agent exits once it is gone. */
    public static final String PARENT_PID = "parent.pid";

    /* Where the agent listens. */
    public static final String TRANSPORT_MODE = "dlagent.transport.mode";
    public static final String UDS_PATH = "dlagent.transport.uds.path";
    public static final String UDS_PERMISSIONS = "dlagent.transport.uds.permissions";
    public static final String GRPC_ADDRESS = "dlagent.grpc.address";
    public static final String GRPC_PORT = "dlagent.grpc.port";
    public static final String TLS_CERT_CHAIN = "dlagent.transport.tcp.tls-cert-chain";
    public static final String TLS_PRIVATE_KEY = "dlagent.transport.tcp.tls-private-key";
    public static final String BEARER_TOKEN_FILE = "dlagent.transport.tcp.bearer-token-file";

    /* What it serves, and how much at once. */
    public static final String MAX_MESSAGE_SIZE_MB = "dlagent.rpc_max_message_size";
    public static final String HANDLER_THREADS = "dlagent.grpc.handler-threads";
    public static final String CATALOG_MANAGEMENT_ENABLED = "dlagent.services.catalog-management-enabled";
    public static final String METRICS_ENABLED = "dlagent.metrics.enabled";
    public static final String METRICS_HOST = "dlagent.metrics.host";
    public static final String METRICS_PORT = "dlagent.metrics.port";

    /* A larger size in bytes would not fit gRPC's int limit. */
    private static final int MAX_MESSAGE_SIZE_MB_LIMIT = Integer.MAX_VALUE / (1024 * 1024);

    private final TransportMode transportMode;
    private final Path udsPath;
    private final String udsPermissions;
    private final String grpcAddress;
    private final int grpcPort;
    private final Path tlsCertChain;
    private final Path tlsPrivateKey;
    private final Path bearerTokenFile;
    private final int maxMessageSizeMb;
    private final int handlerThreads;
    private final boolean catalogManagementEnabled;
    private final boolean metricsEnabled;
    private final String metricsHost;
    private final int metricsPort;
    private final Long parentPid;

    private AgentConfig(DlConfig c) {
        String rawMode = required(c, TRANSPORT_MODE).toUpperCase(Locale.ROOT);
        try {
            transportMode = TransportMode.valueOf(rawMode);
        } catch (IllegalArgumentException e) {
            throw new InvalidConfigException(TRANSPORT_MODE + " must be \"uds\" or \"tcp\"");
        }
        udsPath = Paths.get(required(c, UDS_PATH)).normalize();
        udsPermissions = required(c, UDS_PERMISSIONS);
        grpcAddress = required(c, GRPC_ADDRESS);
        grpcPort = integer(c, GRPC_PORT);
        tlsCertChain = optionalPath(c, TLS_CERT_CHAIN);
        tlsPrivateKey = optionalPath(c, TLS_PRIVATE_KEY);
        bearerTokenFile = optionalPath(c, BEARER_TOKEN_FILE);
        maxMessageSizeMb = integer(c, MAX_MESSAGE_SIZE_MB);
        handlerThreads = integer(c, HANDLER_THREADS);
        catalogManagementEnabled = bool(c, CATALOG_MANAGEMENT_ENABLED);
        metricsEnabled = bool(c, METRICS_ENABLED);
        metricsHost = required(c, METRICS_HOST);
        metricsPort = integer(c, METRICS_PORT);
        parentPid = processId(c, PARENT_PID);
    }

    /** The packaged settings with the environment and the arguments over them, not yet checked. */
    public static DlConfig read(Map<String, String> environment, String... args) {
        try (InputStream in = AgentConfig.class.getResourceAsStream(PROPERTIES_RESOURCE)) {
            if (in == null) {
                throw new IllegalStateException(PROPERTIES_RESOURCE + " is not on the class path");
            }
            DlConfig settings = DlConfig.load(in, environment, args);
            rejectUnknownArguments(settings, args);
            return settings;
        } catch (IOException e) {
            throw new UncheckedIOException("cannot read " + PROPERTIES_RESOURCE, e);
        }
    }

    /*
     * A misspelt --key would otherwise be dropped without a word, and the
     * agent would run on the packaged value: a socket path given under the
     * wrong name, say, and the agent binds the default socket.  Every setting
     * is in application.properties, but for parent.pid, which only whoever
     * starts the agent can know.
     */
    private static void rejectUnknownArguments(DlConfig settings, String[] args) {
        for (String arg : args) {
            if (arg.startsWith("--")) {
                String key = arg.substring(2).split("=", 2)[0];
                if (!settings.declares(key)
                        && !DlConfig.normalise(key).equals(DlConfig.normalise(PARENT_PID))) {
                    throw new InvalidConfigException("unknown setting --" + key);
                }
            }
        }
    }

    /** {@link #read} and {@link #from} in one. */
    public static AgentConfig load(Map<String, String> environment, String... args) {
        return from(read(environment, args));
    }

    /** Types and checks merged settings. */
    public static AgentConfig from(DlConfig settings) {
        AgentConfig config = new AgentConfig(settings);
        config.validate();
        return config;
    }

    private void validate() {
        if (transportMode == TransportMode.UDS) {
            if (!udsPath.isAbsolute()) {
                throw new InvalidConfigException(UDS_PATH + " must be absolute");
            }
            try {
                PosixFilePermissions.fromString(udsPermissions);
            } catch (IllegalArgumentException e) {
                throw new InvalidConfigException(
                        UDS_PERMISSIONS + " must be nine characters like rw-rw----");
            }
        } else {
            requirePort(grpcPort, GRPC_PORT);
            /*
             * TCP leaves the host, and the bearer token rides in the request
             * headers: without TLS it would cross the network in the clear.
             * So there is no plaintext TCP, and no TCP without a token.
             */
            if (tlsCertChain == null || tlsPrivateKey == null) {
                throw new InvalidConfigException("TCP transport requires TLS: set "
                        + TLS_CERT_CHAIN + " and " + TLS_PRIVATE_KEY + ", or use "
                        + TRANSPORT_MODE + "=uds");
            }
            if (bearerTokenFile == null) {
                throw new InvalidConfigException("TCP transport requires a bearer token: set "
                        + BEARER_TOKEN_FILE + ", or use " + TRANSPORT_MODE + "=uds");
            }
            requireReadable(tlsCertChain, TLS_CERT_CHAIN);
            requireReadable(tlsPrivateKey, TLS_PRIVATE_KEY);
            requirePrivateKey(tlsPrivateKey);
            requireReadable(bearerTokenFile, BEARER_TOKEN_FILE);
        }
        if (maxMessageSizeMb < 1 || maxMessageSizeMb > MAX_MESSAGE_SIZE_MB_LIMIT) {
            throw new InvalidConfigException(MAX_MESSAGE_SIZE_MB + " must be between 1 and "
                    + MAX_MESSAGE_SIZE_MB_LIMIT + " (megabytes)");
        }
        if (handlerThreads < 1) {
            throw new InvalidConfigException(HANDLER_THREADS + " must be at least 1");
        }
        if (metricsEnabled) {
            requirePort(metricsPort, METRICS_PORT);
            try {
                // The metrics listener has no TLS and no authentication.
                if (!InetAddress.getByName(metricsHost).isLoopbackAddress()) {
                    throw new InvalidConfigException(METRICS_HOST + " must be a loopback address");
                }
            } catch (UnknownHostException e) {
                throw new InvalidConfigException(METRICS_HOST + " cannot be resolved", e);
            }
        }
    }

    /* The value, trimmed, or null when it is unset or blank. */
    private static String optional(DlConfig c, String key) {
        String value = c.get(key);
        return value == null || value.isBlank() ? null : value.trim();
    }

    private static String required(DlConfig c, String key) {
        String value = optional(c, key);
        if (value == null) {
            throw new InvalidConfigException(key + " is not set");
        }
        return value;
    }

    private static int integer(DlConfig c, String key) {
        String value = required(c, key);
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new InvalidConfigException(key + " must be an integer, not \"" + value + "\"");
        }
    }

    private static boolean bool(DlConfig c, String key) {
        try {
            return c.getBoolean(key, false);
        } catch (IllegalArgumentException e) {
            throw new InvalidConfigException(e.getMessage());
        }
    }

    private static Long processId(DlConfig c, String key) {
        String value = optional(c, key);
        if (value == null) {
            return null;
        }
        try {
            if (value.matches("[1-9][0-9]*")) {
                return Long.parseLong(value);
            }
        } catch (NumberFormatException tooLarge) {
            // Refused below.
        }
        throw new InvalidConfigException(key + " must be a process id");
    }

    private static Path optionalPath(DlConfig c, String key) {
        String value = optional(c, key);
        return value == null ? null : Paths.get(value).toAbsolutePath().normalize();
    }

    private static void requirePort(int port, String key) {
        if (port < 1 || port > 65535) {
            throw new InvalidConfigException(key + " must be between 1 and 65535");
        }
    }

    private static void requireReadable(Path path, String key) {
        if (!Files.isRegularFile(path) || !Files.isReadable(path)) {
            throw new InvalidConfigException(key + " must name a readable regular file: " + path);
        }
    }

    private static final Set<PosixFilePermission> GROUP_OR_OTHERS = EnumSet.of(
            PosixFilePermission.GROUP_READ, PosixFilePermission.GROUP_WRITE, PosixFilePermission.GROUP_EXECUTE,
            PosixFilePermission.OTHERS_READ, PosixFilePermission.OTHERS_WRITE, PosixFilePermission.OTHERS_EXECUTE);

    /*
     * The rule PostgreSQL applies to ssl_key_file.  A key the agent's user
     * owns must give the group and others nothing (0600 or less); one root
     * owns may also be read by the group (0640 or less), so that a key shared
     * through a group such as ssl-cert can be used.
     */
    private static void requirePrivateKey(Path path) {
        try {
            int owner = (Integer) Files.getAttribute(path, "unix:uid");
            Set<PosixFilePermission> mode = EnumSet.copyOf(Files.getPosixFilePermissions(path));
            if (owner == 0) {
                mode.remove(PosixFilePermission.GROUP_READ);
            } else if (owner != OsUser.uid()) {
                return;
            }
            mode.retainAll(GROUP_OR_OTHERS);
            if (!mode.isEmpty()) {
                throw new InvalidConfigException(TLS_PRIVATE_KEY + " gives the group or others access: "
                        + path + " must have mode 0600 or less, or 0640 or less if root owns it");
            }
        } catch (IOException | UnsupportedOperationException e) {
            throw new InvalidConfigException("cannot check the mode of " + TLS_PRIVATE_KEY + ": " + path, e);
        }
    }

    public TransportMode transportMode() { return transportMode; }
    public Path udsPath() { return udsPath; }
    public String udsPermissions() { return udsPermissions; }
    public String grpcAddress() { return grpcAddress; }
    public int grpcPort() { return grpcPort; }
    public Path tlsCertChain() { return tlsCertChain; }
    public Path tlsPrivateKey() { return tlsPrivateKey; }
    public Path bearerTokenFile() { return bearerTokenFile; }
    public int maxMessageSizeMb() { return maxMessageSizeMb; }
    public int handlerThreads() { return handlerThreads; }
    public boolean catalogManagementEnabled() { return catalogManagementEnabled; }
    public boolean metricsEnabled() { return metricsEnabled; }
    public String metricsHost() { return metricsHost; }
    public int metricsPort() { return metricsPort; }
    /** The pid passed as --parent.pid, or null when the agent was started by hand. */
    public Long parentPid() { return parentPid; }
}
