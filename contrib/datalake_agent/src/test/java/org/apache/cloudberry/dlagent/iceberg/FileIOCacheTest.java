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

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;

class FileIOCacheTest {
    private static final class Ticking extends Clock {
        private Instant now = Instant.EPOCH;

        @Override
        public java.time.ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }

    @Test
    void sameCredentialsShareOneFileIoAndOthersDoNot() {
        FileIOCache cache = new FileIOCache(4, Duration.ofMinutes(1), Clock.systemUTC());
        try (FileIOCache.Lease a = cache.acquire(Map.of("s3.access-key-id", "A", "s3.secret-access-key", "x"));
             FileIOCache.Lease b = cache.acquire(Map.of("s3.secret-access-key", "x", "s3.access-key-id", "A"));
             FileIOCache.Lease c = cache.acquire(Map.of("s3.access-key-id", "A", "s3.secret-access-key", "y"))) {
            assertSame(a.io(), b.io());
            assertNotSame(a.io(), c.io());
            assertEquals(3, cache.activeLeases());
        }
        assertEquals(0, cache.activeLeases());
        assertEquals(2, cache.size());
    }

    @Test
    void anEvictedFileIoIsClosedOnlyOnceItsLastLeaseIsReturned() {
        Ticking clock = new Ticking();
        FileIOCache cache = new FileIOCache(2, Duration.ofMinutes(1), clock);
        FileIOCache.Lease held = cache.acquire(Map.of("k", "held"));
        ResolvingFileIO heldIo = (ResolvingFileIO) held.io();
        FileIOCache.Lease one = cache.acquire(Map.of("k", "1"));
        ResolvingFileIO oneIo = (ResolvingFileIO) one.io();
        one.close();
        cache.acquire(Map.of("k", "2")).close();
        assertEquals(2, cache.size(), "one entry over the limit was crowded out");
        assertFalse(heldIo.isClosed(), "but not closed under the request holding it");

        clock.now = clock.now.plus(Duration.ofMinutes(2));
        cache.acquire(Map.of("k", "3")).close();
        assertEquals(1, cache.size(), "the idle entries are gone");
        assertTrue(oneIo.isClosed());
        assertFalse(heldIo.isClosed());
        held.close();
        assertTrue(heldIo.isClosed(), "closed when its last lease came back");
        cache.close();
    }
}
