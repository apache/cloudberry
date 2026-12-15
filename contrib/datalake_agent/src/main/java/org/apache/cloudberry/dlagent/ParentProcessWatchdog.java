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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * Exits the agent once the process that started it is gone.
 *
 * The agent is to be started and supervised by the datalake proxy, a
 * background worker that is not in the tree yet.  That worker will pass its
 * own pid as {@code --parent.pid}.  An agent started by hand has no parent
 * pid, and then the watchdog does nothing: AgentServer does not start it.
 *
 * Polled once a second.  The parent is gone when {@code /proc/<pid>} has
 * vanished, or when the pid now belongs to a process whose command line is
 * not the proxy's, the pid having been reused.  Without this a dead proxy
 * leaves the agent behind, the restarted proxy starts another, and the
 * agents pile up.  It reads /proc, so it works on Linux only.
 */
public final class ParentProcessWatchdog {
    private static final Logger LOG = LoggerFactory.getLogger(ParentProcessWatchdog.class);

    /** What the proxy's command line contains: its background worker type. */
    static final String PARENT_COMMAND = "datalake proxy";

    private final Path processDirectory;

    /*
     * Set by the shutdown hook, so a tick that races an orderly stop does not
     * turn it into a watchdog exit.
     */
    private volatile boolean shuttingDown;

    public ParentProcessWatchdog(String parentPid) {
        this(Paths.get("/proc", parentPid));
    }

    ParentProcessWatchdog(Path processDirectory) {
        this.processDirectory = processDirectory;
    }

    /** Stop exiting on later ticks; called from the shutdown hook. */
    public void shutdown() {
        shuttingDown = true;
    }

    /** One poll: exits the JVM with status 0 if the parent is gone. */
    public void checkOnce() {
        String reason = parentGone();
        if (reason != null && !shuttingDown) {
            LOG.info("exiting: {}", reason);
            System.exit(0);
        }
    }

    /** Why the parent counts as gone, or null while it is alive. */
    String parentGone() {
        if (!Files.exists(processDirectory)) {
            return "parent process " + processDirectory.getFileName() + " no longer exists";
        }
        String commandLine;
        try {
            // /proc/<pid>/cmdline separates the arguments with NULs.
            commandLine = new String(Files.readAllBytes(processDirectory.resolve("cmdline")),
                    StandardCharsets.UTF_8).replace('\0', ' ');
        } catch (NoSuchFileException e) {
            return "parent process " + processDirectory.getFileName() + " no longer exists";
        } catch (IOException e) {
            LOG.error("cannot read the command line of parent process {}",
                    processDirectory.getFileName(), e);
            commandLine = "";
        }
        if (!commandLine.contains(PARENT_COMMAND)) {
            return "process " + processDirectory.getFileName() + " is no longer the "
                    + PARENT_COMMAND + " that started the agent";
        }
        return null;
    }
}
