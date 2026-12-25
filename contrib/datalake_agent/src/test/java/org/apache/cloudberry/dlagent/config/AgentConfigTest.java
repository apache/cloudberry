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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AgentConfigTest {
    private static AgentConfig parse(String... args) {
        return AgentConfig.load(Map.of(), args);
    }

    private static String refusal(String... args) {
        return assertThrows(InvalidConfigException.class, () -> parse(args)).getMessage();
    }

    @Test
    void defaultsAreAUnixSocketWithNothingOptional() {
        AgentConfig config = parse();
        assertEquals(AgentConfig.TransportMode.UDS, config.transportMode());
        assertEquals("/tmp/.s.cloudberry-datalake-agent", config.udsPath().toString());
        assertEquals("rw-rw----", config.udsPermissions());
        assertEquals(64, config.maxMessageSizeMb());
        assertEquals(200, config.handlerThreads());
        assertFalse(config.catalogManagementEnabled());
        assertFalse(config.metricsEnabled());
        assertNull(config.parentPid());
    }

    @Test
    void argumentsBeatTheEnvironmentWhichBeatsTheFile() {
        Map<String, String> env = Map.of("DLAGENT_GRPC_HANDLER_THREADS", "16");
        assertEquals(16, AgentConfig.load(env).handlerThreads());
        assertEquals(8, AgentConfig.load(env, "--dlagent.grpc.handler-threads=8").handlerThreads());
    }

    @Test
    void parentPidComesFromTheArguments() {
        assertEquals(4242L, parse("--parent.pid=4242").parentPid());
        assertTrue(refusal("--parent.pid=../1").contains(AgentConfig.PARENT_PID));
        assertTrue(refusal("--parent.pid=99999999999999999999").contains(AgentConfig.PARENT_PID));
    }

    /* A misspelt argument would otherwise leave the packaged value in force without a word. */
    @Test
    void anArgumentThatNamesNoSettingIsRefused() {
        String message = refusal("--dlagent.transport.uds.pth=/tmp/typo.sock");
        assertEquals("unknown setting --dlagent.transport.uds.pth", message);
        // Relaxed binding still applies, and parent.pid needs no line in the file.
        assertEquals(8, parse("--DLAGENT_GRPC_HANDLER_THREADS=8", "--parent.pid=4242").handlerThreads());
    }

    /* Boolean.parseBoolean would take "yes" for false. */
    @Test
    void aBooleanIsTrueOrFalseAndNothingElse() {
        assertTrue(parse("--dlagent.metrics.enabled=TRUE").metricsEnabled());
        String message = refusal("--dlagent.metrics.enabled=yes");
        assertEquals(AgentConfig.METRICS_ENABLED + " must be true or false, not \"yes\"", message);
        assertTrue(refusal("--dlagent.services.catalog-management-enabled=1")
                .contains(AgentConfig.CATALOG_MANAGEMENT_ENABLED));
    }

    /* As PostgreSQL holds ssl_key_file: a key of the agent's own user gives the group and others nothing. */
    @Test
    void aPrivateKeyTheGroupOrOthersCanReadIsRefused(@TempDir Path dir) throws Exception {
        Path cert = Files.writeString(dir.resolve("cert.pem"), "cert");
        Path key = Files.writeString(dir.resolve("key.pem"), "key");
        Path token = Files.writeString(dir.resolve("token"), "token");
        String[] args = {"--dlagent.transport.mode=tcp",
                "--" + AgentConfig.TLS_CERT_CHAIN + "=" + cert,
                "--" + AgentConfig.TLS_PRIVATE_KEY + "=" + key,
                "--" + AgentConfig.BEARER_TOKEN_FILE + "=" + token};
        for (String mode : new String[] {"rw-r--r--", "rw-r-----", "rw----r--", "rw--w----"}) {
            Files.setPosixFilePermissions(key, PosixFilePermissions.fromString(mode));
            String message = refusal(args);
            assertTrue(message.contains(AgentConfig.TLS_PRIVATE_KEY + " gives the group or others access"),
                    mode + ": " + message);
        }
        for (String mode : new String[] {"rw-------", "r--------"}) {
            Files.setPosixFilePermissions(key, PosixFilePermissions.fromString(mode));
            assertEquals(key, parse(args).tlsPrivateKey(), mode);
        }
    }

    @Test
    void tcpWithoutTlsIsRefused() {
        String message = refusal("--dlagent.transport.mode=tcp");
        assertTrue(message.contains("requires TLS"), message);
        assertTrue(message.contains(AgentConfig.TLS_CERT_CHAIN), message);
    }

    @Test
    void badValuesAreRefusedByKey() {
        assertTrue(refusal("--dlagent.transport.mode=carrier-pigeon").contains(AgentConfig.TRANSPORT_MODE));
        assertTrue(refusal("--dlagent.transport.uds.path=relative.sock").contains(AgentConfig.UDS_PATH));
        assertTrue(refusal("--dlagent.transport.uds.permissions=0660").contains(AgentConfig.UDS_PERMISSIONS));
        assertTrue(refusal("--dlagent.rpc_max_message_size=0").contains(AgentConfig.MAX_MESSAGE_SIZE_MB));
        assertTrue(refusal("--dlagent.rpc_max_message_size=4096").contains(AgentConfig.MAX_MESSAGE_SIZE_MB));
        assertTrue(refusal("--dlagent.grpc.handler-threads=0").contains(AgentConfig.HANDLER_THREADS));
        String notANumber = refusal("--dlagent.grpc.port=many");
        assertTrue(notANumber.contains(AgentConfig.GRPC_PORT) && notANumber.contains("many"), notANumber);
        assertTrue(refusal("--dlagent.transport.uds.path=").contains("is not set"));
    }

    @Test
    void metricsListenOnlyOnLoopback() {
        assertTrue(parse("--dlagent.metrics.enabled=true").metricsEnabled());
        String message = refusal("--dlagent.metrics.enabled=true", "--dlagent.metrics.host=0.0.0.0");
        assertTrue(message.contains("loopback"), message);
    }
}
