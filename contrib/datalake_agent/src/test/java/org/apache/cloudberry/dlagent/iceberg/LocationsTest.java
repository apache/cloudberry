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

import org.apache.cloudberry.dlagent.error.AgentException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LocationsTest {
    /* What may carry a secret is not shown: user information, query, fragment. */
    @Test
    void aShownLocationKeepsNoSecret() {
        assertEquals("s3://bucket/t/metadata/v1.metadata.json",
                Locations.redact("s3://AKIA:SECRET@bucket/t/metadata/v1.metadata.json"));
        assertEquals("s3a://bucket/t", Locations.redact("s3a://bucket/t?X-Amz-Signature=abc#part"));
        assertEquals("file:///data/t", Locations.redact("file://user@/data/t?token=x"));
        assertEquals("file:/data/t", Locations.redact("file:/data/t#x"));
        assertEquals("/data/t?is-a-name", Locations.redact("/data/t?is-a-name"),
                "a bare path has no query: '?' is part of its name");
        assertEquals("", Locations.redact(null));
    }

    /* Every spelling of a place has one canonical form; claims are keyed on it. */
    @Test
    void spellingsOfOnePlaceAreOne() {
        assertEquals(Locations.canonical("s3://b/t"), Locations.canonical("s3a://b/t/"));
        assertEquals(Locations.canonical("s3://b/t"), Locations.canonical("s3n://b//t"));
        assertEquals(Locations.canonical("/data/t"), Locations.canonical("file:///data/t"));
        assertEquals(Locations.canonical("/data/t"), Locations.canonical("file:/data//t/"));
        assertEquals("s3://b/t", Locations.canonical("S3A://b/t"));
        assertFalse(Locations.canonical("s3://b/t").equals(Locations.canonical("s3://c/t")));
        assertFalse(Locations.canonical("s3://b/t").equals(Locations.canonical("file:///b/t")));
        assertThrows(AgentException.class, () -> Locations.canonical("hdfs://nn/t"));
    }

    /* Inside is same storage, same bucket, below the path on a segment boundary, and no dot segments. */
    @Test
    void whatIsInsideATable() {
        Locations.TableRoot s3 = Locations.root("s3://bucket/warehouse/t");
        assertTrue(s3.contains("s3://bucket/warehouse/t/data/a.parquet"));
        assertTrue(s3.contains("s3a://bucket/warehouse/t/data/a.parquet"));
        assertTrue(s3.contains("s3n://bucket/warehouse/t/metadata/v1.metadata.json"));
        assertFalse(s3.contains("s3://bucket/warehouse/t2/data/a.parquet"), "a sibling with the same prefix");
        assertFalse(s3.contains("s3://other/warehouse/t/data/a.parquet"), "another bucket");
        assertFalse(s3.contains("file:///warehouse/t/data/a.parquet"), "the agent's own disk");
        assertFalse(s3.contains("/warehouse/t/data/a.parquet"));
        assertFalse(s3.contains("s3://bucket/warehouse/t/data/../../u/a.parquet"));
        assertFalse(s3.contains("s3://bucket/warehouse/t/./a.parquet"));
        assertFalse(s3.contains("s3://bucket/warehouse/t"), "the location itself is not a file in it");
        assertFalse(s3.contains("hdfs://nn/warehouse/t/a.parquet"));
        assertFalse(s3.contains(""));

        Locations.TableRoot trailing = Locations.root("s3://bucket/warehouse/t/");
        assertTrue(trailing.contains("s3://bucket/warehouse/t/data/a.parquet"));

        Locations.TableRoot local = Locations.root("file:/data/t");
        assertTrue(local.contains("/data/t/data/a.parquet"));
        assertTrue(local.contains("file:///data/t/data/a.parquet"));
        assertTrue(local.contains("file:/data/t//data/a.parquet"));
        assertFalse(local.contains("file:///data/t/../u/a.parquet"));
        assertTrue(local.contains("file:///data/t/%2E%2E/u/a.parquet"),
                "a path is taken as it is: \"%2E%2E\" is a directory of that name, not \"..\"");
        assertFalse(local.contains("file:///data/u/a.parquet"));
        assertFalse(local.contains("s3://data/t/a.parquet"));
    }

    /*
     * S3 reads a key only up to a '?' or a '#', so an S3 location with
     * either names another object than its spelling: refused wherever it is
     * met, as a request's location, as a file a table names, and on the way
     * to S3.  A local path is a path, and may hold both.
     */
    @Test
    void anS3LocationWithAQueryOrFragmentIsRefused() {
        for (String spelt : new String[] {
                "s3://bucket/t/metadata/00001-x.metadata.json?x",
                "s3a://bucket/t/metadata/00001-x.metadata.json#x",
                "S3N://bucket/t?/metadata/00001-x.metadata.json",
                "s3://bucket#x/t/metadata/00001-x.metadata.json"}) {
            AgentException place = assertThrows(AgentException.class, () -> Locations.place(spelt), spelt);
            assertEquals(AgentException.Code.INVALID_ARGUMENT, place.code(), spelt);
            assertThrows(AgentException.class, () -> Locations.canonical(spelt), spelt);
            assertThrows(AgentException.class, () -> ResolvingFileIO.parseS3Uri(spelt, false), spelt);
            assertThrows(AgentException.class, () -> new TableAccess("t", spelt, "", java.util.Map.of()), spelt);
            assertThrows(AgentException.class, () -> new TableAccess("t", "", spelt, java.util.Map.of()), spelt);
            assertFalse(Locations.root("s3://bucket/t").contains(spelt), spelt);
        }
        assertEquals("/data/t?v=1#a", Locations.place("/data/t?v=1#a").path());
        assertEquals("/data/t?v=1#a", Locations.place("file:///data/t?v=1#a").path());
        new TableAccess("t", "file:///data/t/metadata/00001-x?.metadata.json", "/data/t#1", java.util.Map.of());
    }
}
