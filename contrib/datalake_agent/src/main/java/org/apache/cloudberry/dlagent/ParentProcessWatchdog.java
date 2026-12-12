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

import org.apache.cloudberry.dlagent.config.AgentConfig;
import org.apache.cloudberry.dlagent.config.InvalidConfigException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.function.LongSupplier;

/**
 * Exits the agent once the process that started it is gone.
 *
 * The agent is to be started and supervised by the datalake proxy, a
 * background worker that is not in the tree yet.  That worker will start the
 * JVM itself, as its own child, and pass its own pid as {@code --parent.pid}.
 * An agent started by hand has no parent pid, and then the watchdog does
 * nothing: AgentServer does not start it.
 *
 * Polled once a second.  The parent is gone once it is no longer the agent's
 * parent: when a process exits, its children are handed to init or to the
 * nearest subreaper, so the agent's parent pid changes, and it never changes
 * back, whichever process is given the old pid later.  Only the agent's own
 * parent is looked up, so another user's process, or one /proc hides, is
 * never read, and nothing here is specific to Linux.  Without the watchdog a
 * dead proxy leaves the agent behind, the restarted proxy starts another,
 * and the agents pile up.
 */
public final class ParentProcessWatchdog {
    private static final Logger LOG = LoggerFactory.getLogger(ParentProcessWatchdog.class);

    private final long parentPid;
    private final LongSupplier currentParent;

    /*
     * Set by the shutdown hook, so a tick that races an orderly stop does not
     * turn it into a watchdog exit.
     */
    private volatile boolean shuttingDown;

    public ParentProcessWatchdog(long parentPid) {
        this(parentPid, ParentProcessWatchdog::currentParentPid);
    }

    ParentProcessWatchdog(long parentPid, LongSupplier currentParent) {
        this.parentPid = parentPid;
        this.currentParent = currentParent;
    }

    /** The agent's parent pid now, or -1 if it has none that can be looked up. */
    static long currentParentPid() {
        return ProcessHandle.current().parent().map(ProcessHandle::pid).orElse(-1L);
    }

    /**
     * Refuses to start under a parent pid that is not the agent's parent:
     * the first poll would stop the agent anyway, without saying why.  A
     * shell between the proxy and the JVM that does not exec it is the
     * likely cause, or a proxy that has already exited.
     */
    public void requireParent() {
        long actual = currentParent.getAsLong();
        if (actual != parentPid) {
            throw new InvalidConfigException("--" + AgentConfig.PARENT_PID + "=" + parentPid
                    + " is not the agent's parent process, " + actual
                    + ": that process must start the agent's JVM itself, and still be running");
        }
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
        long actual = currentParent.getAsLong();
        if (actual == parentPid) {
            return null;
        }
        return "parent process " + parentPid + " is gone: the agent's parent is now "
                + (actual < 0 ? "unknown" : "process " + actual);
    }
}
