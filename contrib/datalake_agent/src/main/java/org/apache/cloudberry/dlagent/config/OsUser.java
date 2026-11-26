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
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * The operating-system user the agent runs as, by uid.
 *
 * A file's owner is compared with it as a number: a uid with no passwd
 * entry, which containers often run under, has no name to compare -- the
 * JVM's user.name is then "?", while the file's owner reads as the number.
 * JDK 17's com.sun.security.auth.module.UnixSystem is no way out either: for
 * such a uid it reports 0.
 */
public final class OsUser {
    private OsUser() {
    }

    /** The agent's effective uid. */
    public static long uid() {
        return Holder.UID;
    }

    private static final class Holder {
        static final long UID = lookUp();
    }

    /*
     * On Linux /proc/self belongs to the process's effective uid; elsewhere a
     * file the agent creates does.
     */
    private static long lookUp() {
        try {
            Path self = Paths.get("/proc/self");
            if (Files.isDirectory(self)) {
                return ((Number) Files.getAttribute(self, "unix:uid")).longValue();
            }
            Path probe = Files.createTempFile("datalake-agent-uid", null);
            try {
                return ((Number) Files.getAttribute(probe, "unix:uid")).longValue();
            } finally {
                Files.delete(probe);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot tell which uid the agent runs as", e);
        }
    }
}
