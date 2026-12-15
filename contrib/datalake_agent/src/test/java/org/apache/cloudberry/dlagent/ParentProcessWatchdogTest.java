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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The watchdog's verdict, against a directory laid out like /proc/<pid>. */
class ParentProcessWatchdogTest {
    @TempDir Path proc;

    private Path process(String pid, String commandLine) throws Exception {
        Path directory = Files.createDirectories(proc.resolve(pid));
        if (commandLine != null) {
            Files.write(directory.resolve("cmdline"), commandLine.getBytes(StandardCharsets.UTF_8));
        }
        return directory;
    }

    @Test
    void aLiveProxyIsLeftAlone() throws Exception {
        assertNull(new ParentProcessWatchdog(process("100", "postgres: datalake proxy   \0")).parentGone());
    }

    @Test
    void aVanishedParentIsGone() {
        String reason = new ParentProcessWatchdog(proc.resolve("101")).parentGone();
        assertTrue(reason != null && reason.contains("no longer exists"), reason);
    }

    @Test
    void aPidReusedByAnotherProcessIsGone() throws Exception {
        String reason = new ParentProcessWatchdog(process("102", "/bin/bash\0-c\0sleep 60\0")).parentGone();
        assertTrue(reason != null && reason.contains("is no longer the datalake proxy"), reason);
    }

    @Test
    void aProcessWithoutACommandLineIsGone() throws Exception {
        String reason = new ParentProcessWatchdog(process("103", null)).parentGone();
        assertTrue(reason != null && reason.contains("no longer exists"), reason);
    }
}
