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

import org.apache.cloudberry.dlagent.config.InvalidConfigException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The watchdog's verdict, from the agent's parent pid as it would read it. */
class ParentProcessWatchdogTest {
    @Test
    void whileTheParentIsTheAgentsParentItIsAlive() {
        ParentProcessWatchdog watchdog = new ParentProcessWatchdog(4242, () -> 4242);
        assertDoesNotThrow(watchdog::requireParent);
        assertNull(watchdog.parentGone());
    }

    /* Its parent gone, the agent is handed to init or a subreaper, whatever process has the old pid now. */
    @Test
    void anotherParentMeansTheParentIsGone() {
        String reason = new ParentProcessWatchdog(4242, () -> 1).parentGone();
        assertTrue(reason != null && reason.contains("parent process 4242 is gone")
                && reason.contains("now process 1"), reason);
    }

    @Test
    void aParentThatCannotBeLookedUpIsGone() {
        String reason = new ParentProcessWatchdog(4242, () -> -1).parentGone();
        assertTrue(reason != null && reason.contains("now unknown"), reason);
    }

    @Test
    void aPidThatIsNotTheAgentsParentIsRefusedAtStart() {
        InvalidConfigException e = assertThrows(InvalidConfigException.class,
                new ParentProcessWatchdog(4242, () -> 4343)::requireParent);
        assertTrue(e.getMessage().contains("--parent.pid=4242 is not the agent's parent process, 4343"),
                e.getMessage());
    }

    /* The real lookup: this JVM's parent is its parent, and this JVM is not its own. */
    @Test
    void theRealParentIsFound() {
        long parent = ProcessHandle.current().parent().orElseThrow().pid();
        assertNull(new ParentProcessWatchdog(parent).parentGone());
        assertThrows(InvalidConfigException.class,
                new ParentProcessWatchdog(ProcessHandle.current().pid())::requireParent);
    }
}
