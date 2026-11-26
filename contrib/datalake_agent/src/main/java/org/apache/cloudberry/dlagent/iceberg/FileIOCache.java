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
package org.apache.cloudberry.dlagent.iceberg;

import org.apache.iceberg.io.FileIO;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * One FileIO per distinct storage configuration, shared by the requests that
 * send it.
 *
 * An S3FileIO owns an S3 client, with its connection pool and threads; making
 * one per request would put that cost, and its garbage, on every call.  So a
 * FileIO is kept for as long as requests keep arriving with the same
 * properties, evicted on subsequent {@link #acquire} calls once idle or
 * crowded out, and closed on {@link #close()} at shutdown.
 *
 * The key is a digest of every property, credentials included, so a request
 * never reaches storage with credentials another request sent: two users
 * mapped to the same bucket with different keys get two clients.  A request
 * that sends no keys gets an S3FileIO on the AWS SDK's default credentials
 * chain, which reaches storage as the agent's host allows -- its environment,
 * profile files, or instance role -- just as datalake_fdw's own S3 client
 * does when a user mapping has no keys.  The digest stands in for the
 * properties so that the map holds no credential as a key.
 *
 * A FileIO is handed out as a lease.  One that is evicted while leased is
 * closed when the last lease is returned, never under a request using it.
 */
public final class FileIOCache implements AutoCloseable {
    static final int DEFAULT_MAX_ENTRIES = 32;
    static final Duration DEFAULT_IDLE = Duration.ofMinutes(10);

    private final int maxEntries;
    private final long idleMillis;
    private final Clock clock;
    private final LinkedHashMap<String, Entry> entries = new LinkedHashMap<>(16, 0.75f, true);

    public FileIOCache() {
        this(DEFAULT_MAX_ENTRIES, DEFAULT_IDLE, Clock.systemUTC());
    }

    FileIOCache(int maxEntries, Duration idle, Clock clock) {
        if (maxEntries < 1) {
            throw new IllegalArgumentException("maxEntries must be positive");
        }
        this.maxEntries = maxEntries;
        this.idleMillis = idle.toMillis();
        this.clock = clock;
    }

    /** A FileIO for these properties, to be returned with {@link Lease#close()}. */
    public Lease acquire(Map<String, String> properties) {
        String key = digest(properties);
        List<Entry> retired = new ArrayList<>();
        Entry entry;
        synchronized (this) {
            long now = clock.millis();
            entry = entries.get(key);
            if (entry == null) {
                entry = new Entry(new ResolvingFileIO(properties));
                entries.put(key, entry);
            }
            entry.leases++;
            entry.lastUsed = now;
            Iterator<Map.Entry<String, Entry>> it = entries.entrySet().iterator();
            while (it.hasNext()) {
                Map.Entry<String, Entry> candidate = it.next();
                Entry e = candidate.getValue();
                boolean crowded = entries.size() > maxEntries;
                boolean idle = now - e.lastUsed >= idleMillis;
                if (e != entry && (crowded || idle)) {
                    it.remove();
                    e.evicted = true;
                    if (e.leases == 0) {
                        retired.add(e);
                    }
                }
            }
        }
        retired.forEach(Entry::closeQuietly);
        return new Lease(this, entry);
    }

    synchronized int size() {
        return entries.size();
    }

    /** Leases not yet returned; a request that ended, however it ended, holds none. */
    public synchronized int activeLeases() {
        return entries.values().stream().mapToInt(e -> e.leases).sum();
    }

    private void release(Entry entry) {
        boolean close;
        synchronized (this) {
            entry.leases--;
            entry.lastUsed = clock.millis();
            close = entry.evicted && entry.leases == 0;
        }
        if (close) {
            entry.closeQuietly();
        }
    }

    @Override
    public void close() {
        List<Entry> toClose = new ArrayList<>();
        synchronized (this) {
            for (Entry e : entries.values()) {
                e.evicted = true;
                if (e.leases == 0) {
                    toClose.add(e);
                }
            }
            entries.clear();
        }
        toClose.forEach(Entry::closeQuietly);
    }

    static String sha256(String value) {
        MessageDigest digest = newSha256();
        return HexFormat.of().formatHex(digest.digest(value.getBytes(StandardCharsets.UTF_8)));
    }

    private static MessageDigest newSha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }

    private static String digest(Map<String, String> properties) {
        MessageDigest digest = newSha256();
        new TreeMap<>(properties).forEach((k, v) -> {
            digest.update(k.getBytes(StandardCharsets.UTF_8));
            digest.update((byte) 0);
            digest.update(v.getBytes(StandardCharsets.UTF_8));
            digest.update((byte) 0xff);
        });
        return HexFormat.of().formatHex(digest.digest());
    }

    private static final class Entry {
        private final ResolvingFileIO io;
        private int leases;
        private long lastUsed;
        private boolean evicted;

        private Entry(ResolvingFileIO io) {
            this.io = io;
        }

        private void closeQuietly() {
            try {
                io.close();
            } catch (RuntimeException ignored) {
                // Closing an idle client; nothing is waiting on the outcome.
            }
        }
    }

    /** A FileIO in use by one request. */
    public static final class Lease implements AutoCloseable {
        private final FileIOCache cache;
        private final Entry entry;
        private boolean closed;

        private Lease(FileIOCache cache, Entry entry) {
            this.cache = cache;
            this.entry = entry;
        }

        public FileIO io() {
            return entry.io;
        }

        @Override
        public void close() {
            if (!closed) {
                closed = true;
                cache.release(entry);
            }
        }
    }
}
