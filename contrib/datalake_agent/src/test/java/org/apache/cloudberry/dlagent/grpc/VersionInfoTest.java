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

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class VersionInfoTest {
    private final VersionInfo versions = new VersionInfo("1.4.2", "1.2.0");

    @Test
    void servesFromTheMinimumMinorUpToAnyMinorOfTheSameMajor() {
        for (String client : new String[] {"1.2.0", "1.2.9", "1.4.0", "1.4.2", "1.7.0"}) {
            assertEquals(Optional.empty(), versions.refusal(client), client);
        }
    }

    @Test
    void refusesOlderAndOtherMajorsNamingBothVersions() {
        String older = versions.refusal("1.1.9").orElseThrow();
        assertTrue(older.contains("1.1.9") && older.contains("1.2.0") && older.contains("1.4.2"), older);
        String major = versions.refusal("2.0.0").orElseThrow();
        assertTrue(major.contains("2.0.0") && major.contains("1.4.2"), major);
        String none = versions.refusal(null).orElseThrow();
        assertTrue(none.contains("1.4.2") && none.contains("1.2.0"), none);
        assertTrue(versions.refusal("1.4").isPresent());
        assertTrue(versions.refusal("v1.4.2").isPresent());
    }

    @Test
    void theBuildsOwnVersionsAreConsistent() {
        VersionInfo built = VersionInfo.load();
        assertEquals(Optional.empty(), built.refusal(built.serverVersion()));
        assertEquals(Optional.empty(), built.refusal(built.minClientVersion()));
    }

    @Test
    void aMinimumNewerThanTheServerIsABuildError() {
        assertThrows(IllegalStateException.class, () -> new VersionInfo("1.2.0", "1.3.0"));
        assertThrows(IllegalStateException.class, () -> new VersionInfo("2.0.0", "1.0.0"));
        assertThrows(IllegalStateException.class, () -> new VersionInfo("${dlagent.contract-version}", "1.0.0"));
    }
}
