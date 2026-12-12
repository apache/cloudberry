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

import org.apache.cloudberry.dlagent.proto.ResponseHeader;

import java.io.IOException;
import java.io.InputStream;
import java.util.Optional;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The contract versions this agent speaks and accepts, and the rule for
 * comparing them (proto/README.md, "Version handshake").
 *
 * The numbers come from pom.xml through version.properties.
 */
public final class VersionInfo {
    private static final Pattern VERSION = Pattern.compile("(\\d+)\\.(\\d+)\\.(\\d+)");

    private final String serverVersion;
    private final String minClientVersion;
    private final int[] server;
    private final int[] minimum;

    public VersionInfo(String serverVersion, String minClientVersion) {
        this.server = parse(serverVersion).orElseThrow(() ->
                new IllegalStateException("contract version is not MAJOR.MINOR.PATCH: " + serverVersion));
        this.minimum = parse(minClientVersion).orElseThrow(() ->
                new IllegalStateException("minimum client version is not MAJOR.MINOR.PATCH: "
                        + minClientVersion));
        if (server[0] != minimum[0] || compare(minimum, server) > 0) {
            throw new IllegalStateException("minimum client version " + minClientVersion
                    + " must be in the same major as, and no newer than, " + serverVersion);
        }
        this.serverVersion = serverVersion;
        this.minClientVersion = minClientVersion;
    }

    public static VersionInfo load() {
        Properties properties = new Properties();
        try (InputStream input = VersionInfo.class.getResourceAsStream("/version.properties")) {
            if (input == null) {
                throw new IllegalStateException("version.properties is missing from the jar");
            }
            properties.load(input);
        } catch (IOException e) {
            throw new IllegalStateException("cannot read version.properties", e);
        }
        return new VersionInfo(properties.getProperty("contract.version", "").trim(),
                properties.getProperty("min.client.version", "").trim());
    }

    public String serverVersion() {
        return serverVersion;
    }

    public String minClientVersion() {
        return minClientVersion;
    }

    /**
     * Why a client of this version is refused, or empty when it is served.
     * Compatibility is decided on MAJOR.MINOR: a client whose MAJOR differs
     * is refused outright, and one older than the minimum is refused too.
     * Every refusal names both versions.
     */
    public Optional<String> refusal(String clientVersion) {
        if (clientVersion == null || clientVersion.isBlank()) {
            return Optional.of("the client sent no contract version (x-cloudberry-client-version);"
                    + " this agent speaks " + serverVersion
                    + " and serves clients from " + minClientVersion);
        }
        Optional<int[]> parsed = parse(clientVersion.trim());
        if (parsed.isEmpty()) {
            return Optional.of("client contract version \"" + clientVersion.trim()
                    + "\" is not MAJOR.MINOR.PATCH; this agent speaks " + serverVersion
                    + " and serves clients from " + minClientVersion);
        }
        int[] client = parsed.get();
        if (client[0] != server[0]) {
            return Optional.of("client contract version " + clientVersion.trim()
                    + " is a different major version from this agent's " + serverVersion);
        }
        if (compare(client, minimum) < 0) {
            return Optional.of("client contract version " + clientVersion.trim()
                    + " is older than " + minClientVersion
                    + ", the oldest this agent (contract version " + serverVersion
                    + ") serves");
        }
        return Optional.empty();
    }

    public ResponseHeader responseHeader() {
        return ResponseHeader.newBuilder()
                .setServerVersion(serverVersion)
                .setMinClientVersion(minClientVersion)
                .build();
    }

    private static Optional<int[]> parse(String value) {
        if (value == null) {
            return Optional.empty();
        }
        Matcher m = VERSION.matcher(value);
        if (!m.matches()) {
            return Optional.empty();
        }
        try {
            return Optional.of(new int[] {
                    Integer.parseInt(m.group(1)), Integer.parseInt(m.group(2)),
                    Integer.parseInt(m.group(3))});
        } catch (NumberFormatException overflow) {
            return Optional.empty();
        }
    }

    /* MAJOR.MINOR only: a patch release never changes what the contract means. */
    private static int compare(int[] a, int[] b) {
        if (a[0] != b[0]) {
            return Integer.compare(a[0], b[0]);
        }
        return Integer.compare(a[1], b[1]);
    }
}
