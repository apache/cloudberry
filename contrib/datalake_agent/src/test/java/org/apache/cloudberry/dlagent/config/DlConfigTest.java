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

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * DlConfig's rules: precedence, relaxed binding and placeholders.  They follow
 * Spring Boot's, so that the agent's settings are given the way most Java
 * services take theirs.
 */
class DlConfigTest {
    private static DlConfig load(String properties, Map<String, String> env, String... args)
            throws Exception {
        return DlConfig.load(new ByteArrayInputStream(properties.getBytes(StandardCharsets.UTF_8)),
                env, args);
    }

    @Test
    void commandLineBeatsTheFile() throws Exception {
        DlConfig c = load("dlagent.metrics.enabled=true\n", Map.of(), "--dlagent.metrics.enabled=false");
        assertFalse(c.getBoolean("dlagent.metrics.enabled", true));
    }

    @Test
    void environmentBeatsTheFileAndLosesToTheCommandLine() throws Exception {
        Map<String, String> env = Map.of("DLAGENT_GRPC_PORT", "4889");
        assertEquals(4889, load("dlagent.grpc.port=3889\n", env).getInt("dlagent.grpc.port", 0));
        assertEquals(5889, load("dlagent.grpc.port=3889\n", env, "--dlagent.grpc.port=5889")
                .getInt("dlagent.grpc.port", 0));
    }

    /** An environment variable that names no setting must not shadow one; PATH and HOME are always there. */
    @Test
    void unrelatedEnvironmentEntriesAreIgnored() throws Exception {
        DlConfig c = load("dlagent.grpc.port=3889\n", Map.of("PATH", "/usr/bin", "HOME", "/root"));
        assertEquals(3889, c.getInt("dlagent.grpc.port", 0));
        assertNull(c.get("path"));
        assertNull(c.get("home"));
    }

    @Test
    void relaxedBinding() throws Exception {
        DlConfig c = load("dlagent.transport.uds.path=/tmp/a.sock\n", Map.of());
        assertEquals("/tmp/a.sock", c.get("dlagent.transport.uds.path"));
        assertEquals("/tmp/a.sock", c.get("dlagent.transport.udsPath"));
        assertEquals("/tmp/a.sock", c.get("DLAGENT_TRANSPORT_UDS_PATH"));
    }

    @Test
    void argumentsWithoutAValueMeanTrueAndOthersAreIgnored() throws Exception {
        DlConfig c = load("", Map.of(), "--dlagent.metrics.enabled", "stray", "-x=1");
        assertTrue(c.getBoolean("dlagent.metrics.enabled", false));
        assertNull(c.get("stray"));
        assertNull(c.get("x"));
    }

    @Test
    void numbersAndBooleans() throws Exception {
        DlConfig c = load("a.count=8\na.flag=true\na.blank=\n", Map.of());
        assertEquals(8, c.getInt("a.count", 0));
        assertTrue(c.getBoolean("a.flag", false));
        assertEquals(3, c.getInt("a.blank", 3));
        assertEquals(3, c.getInt("a.missing", 3));
        assertThrows(NumberFormatException.class, () -> load("a.count=many\n", Map.of()).getInt("a.count", 0));
    }

    /** In ${A:B} the text after the colon is a literal, not a second variable. */
    @Test
    void placeholderFallbackIsALiteral() throws Exception {
        String props = "logging.file.path=${COORDINATOR_DATA_DIRECTORY:fallback}/log\n";
        assertEquals("/data/coord/log", load(props, Map.of("COORDINATOR_DATA_DIRECTORY", "/data/coord"))
                .get("logging.file.path"));
        assertEquals("fallback/log", load(props, Map.of("fallback", "/elsewhere"))
                .get("logging.file.path"));
    }

    /** Unresolved and without a fallback, a placeholder stays as written, for the caller to notice. */
    @Test
    void unresolvedPlaceholderStaysAsWritten() throws Exception {
        assertEquals("${COORDINATOR_DATA_DIRECTORY}/log",
                load("logging.file.path=${COORDINATOR_DATA_DIRECTORY}/log\n", Map.of()).get("logging.file.path"));
    }

    @Test
    void placeholdersResolveAgainstOtherSettings() throws Exception {
        DlConfig c = load("a=hello\nb=${a} world\n", Map.of(), "--a=goodbye");
        assertEquals("goodbye world", c.get("b"));
    }

    /** There is no depth limit: a chain of references without a cycle resolves however long it is. */
    @Test
    void longChainsOfReferencesResolve() throws Exception {
        StringBuilder props = new StringBuilder();
        for (int i = 0; i < 20; i++) {
            props.append("k").append(i).append("=${k").append(i + 1).append("}\n");
        }
        props.append("k20=end\n");
        assertEquals("end", load(props.toString(), Map.of()).get("k0"));
    }

    /** A name used twice in one value is not a cycle. */
    @Test
    void aNameUsedTwiceInOneValueIsNotACycle() throws Exception {
        assertEquals("x-x", load("a=x\nb=${a}-${a}\n", Map.of()).get("b"));
    }

    /** A chain that comes back to a name it is resolving is an error naming the chain. */
    @Test
    void aCycleIsAnErrorThatNamesIt() {
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> load("a=${b}\nb=${c}\nc=${a}\n", Map.of()).get("a"));
        assertEquals("placeholder cycle: ${b} -> ${c} -> ${a} -> ${b}", e.getMessage());
        e = assertThrows(IllegalStateException.class, () -> load("a=${a}\n", Map.of()).get("a"));
        assertEquals("placeholder cycle: ${a} -> ${a}", e.getMessage());
    }

    /** Relaxed binding could fold two different keys of the file into one; that is an error, not a silent loss. */
    @Test
    void indistinguishableKeysInTheFileAreRejected() {
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> load("a.bc=1\nab.c=2\n", Map.of()));
        assertTrue(e.getMessage().contains("indistinguishable"), e.getMessage());
    }

    /** Read from the class path, as the agent reads it. */
    @Test
    void theShippedFileLoadsWithoutCollisions() {
        DlConfig c = AgentConfig.read(Map.of());
        assertEquals("uds", c.get(AgentConfig.TRANSPORT_MODE));
        assertEquals("${COORDINATOR_DATA_DIRECTORY}/log", c.get(AgentConfig.LOG_PATH));
    }
}
