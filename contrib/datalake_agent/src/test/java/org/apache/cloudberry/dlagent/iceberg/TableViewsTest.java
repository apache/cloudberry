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

import com.google.protobuf.Value;
import org.apache.cloudberry.dlagent.proto.AuditContext;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;

/** How table versions and rewrite groups are shown in responses. */
class TableViewsTest {
    @TempDir
    Path dir;

    private final FileIOCache ios = new FileIOCache();

    @AfterEach
    void tearDown() {
        ios.close();
    }

    /*
     * A Struct holds numbers as doubles, exact only up to 2^53, so the 64-bit
     * counts go as decimal strings: as a double, 2^53 + 1 would arrive as
     * 2^53.
     */
    @Test
    void sixtyFourBitCountsAreSentExactly() {
        long big = (1L << 53) + 1;
        IcebergTables tables = new IcebergTables(ios, new OperationClaims());
        String location = dir.toUri() + "t";
        IcebergTables.Created created = tables.create(new TableAccess("t", "", location, Map.of()),
                IcebergTablesTest.SCHEMA, PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of(),
                "create-1", null);
        TableMetadata base = created.metadata();
        IcebergTables.Staged staged = tables.stageAppend(
                new TableAccess("t", created.metadataLocation(), "", Map.of()),
                new IcebergTables.WriteChange(List.of(IcebergTablesTest.data(location + "/data/a.parquet", big, big)),
                        null, base.uuid(), "insert-1", AuditContext.getDefaultInstance(), Map.of()));

        Value recordCount = TableViews.statistics(staged.metadata().currentSnapshot())
                .getFieldsOrThrow(TableViewKeys.Statistics.RECORD_COUNT);
        List<FileGroups.Group> groups = tables.planFileGroups(
                new TableAccess("t", staged.metadataLocation(), "", Map.of()), null, Long.MAX_VALUE, 1);
        Value totalBytes = TableViews.fileGroup(groups.get(0)).getAttributes()
                .getFieldsOrThrow(TableViewKeys.FileGroup.TOTAL_BYTES);
        assertAll(
                () -> assertEquals("9007199254740993", recordCount.getStringValue(),
                        "record_count: " + recordCount),
                () -> assertEquals("9007199254740993", totalBytes.getStringValue(),
                        "total_bytes: " + totalBytes));
    }
}
