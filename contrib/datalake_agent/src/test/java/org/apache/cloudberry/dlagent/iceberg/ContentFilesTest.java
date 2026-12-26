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
import org.apache.cloudberry.dlagent.proto.ColumnStats;
import org.apache.cloudberry.dlagent.proto.FileContent;
import org.apache.cloudberry.dlagent.proto.FileMeta;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/*
 * A file's partition_json is Iceberg's single-value JSON for each field's
 * result type, read into the partition the commit records and written back the
 * same from it -- for the result types the partition strings could not carry
 * (timestamp, time, binary) as much as for the rest.
 */
class ContentFilesTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "i", Types.IntegerType.get()),
            Types.NestedField.optional(2, "l", Types.LongType.get()),
            Types.NestedField.optional(3, "s", Types.StringType.get()),
            Types.NestedField.optional(4, "d", Types.DateType.get()),
            Types.NestedField.optional(5, "ts", Types.TimestampType.withoutZone()),
            Types.NestedField.optional(6, "tz", Types.TimestampType.withZone()),
            Types.NestedField.optional(7, "t", Types.TimeType.get()),
            Types.NestedField.optional(8, "b", Types.BinaryType.get()),
            Types.NestedField.optional(9, "n", Types.DecimalType.of(9, 2)),
            Types.NestedField.optional(10, "u", Types.UUIDType.get()),
            Types.NestedField.optional(11, "f", Types.DoubleType.get()),
            Types.NestedField.optional(12, "o", Types.BooleanType.get()));

    private static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA)
            .identity("i").identity("l").identity("s").identity("d").identity("ts")
            .identity("tz").identity("t").identity("b").identity("n").identity("u")
            .identity("f").identity("o")
            .day("ts", "ts_day").month("d", "d_month").hour("tz", "tz_hour")
            .bucket("s", 16, "s_bucket").truncate("s", 3, "s_trunc").truncate("b", 2, "b_trunc")
            .build();

    private static final String JSON = "{\"i\":34,\"l\":-9223372036854775808,\"s\":\"iceberg\","
            + "\"d\":\"2017-11-16\",\"ts\":\"2017-11-16T22:31:08.000001\","
            + "\"tz\":\"2017-11-16T22:31:08+00:00\",\"t\":\"22:31:08.5\",\"b\":\"00FF0102\","
            + "\"n\":\"14.20\",\"u\":\"f79c3e09-677c-4bbd-a479-3f349cb785e7\",\"f\":1.5,\"o\":true,"
            + "\"ts_day\":\"2017-11-16\",\"d_month\":574,\"tz_hour\":419686,"
            + "\"s_bucket\":9,\"s_trunc\":\"ice\",\"b_trunc\":\"00FF\"}";

    private static FileMeta file(String partitionJson, int content) {
        return FileMeta.newBuilder().setPath("s3://b/t/data/f.parquet")
                .setFormat(org.apache.cloudberry.dlagent.proto.FileFormat.FILE_FORMAT_PARQUET)
                .setFileSize(10).setRecordCount(1)
                .setContent(content == 0 ? org.apache.cloudberry.dlagent.proto.FileContent.FILE_CONTENT_DATA
                        : org.apache.cloudberry.dlagent.proto.FileContent.FILE_CONTENT_POSITION_DELETES)
                .setPartitionJson(partitionJson).build();
    }

    @Test
    void everyResultTypeIsReadAsItsOwnValue() {
        DataFile data = ContentFiles.dataFile(file(JSON, 0), SPEC);
        assertEquals(34, data.partition().get(0, Integer.class));
        assertEquals(Long.MIN_VALUE, data.partition().get(1, Long.class));
        assertEquals("iceberg", data.partition().get(2, CharSequence.class).toString());
        assertEquals(17486, data.partition().get(3, Integer.class));
        assertEquals(1510871468000001L, data.partition().get(4, Long.class));
        assertEquals(1510871468000000L, data.partition().get(5, Long.class));
        assertEquals(81068500000L, data.partition().get(6, Long.class));
        assertEquals(ByteBuffer.wrap(new byte[]{0, (byte) 0xff, 1, 2}),
                data.partition().get(7, ByteBuffer.class));
        assertEquals(new BigDecimal("14.20"), data.partition().get(8, BigDecimal.class));
        assertEquals(UUID.fromString("f79c3e09-677c-4bbd-a479-3f349cb785e7"),
                data.partition().get(9, UUID.class));
        assertEquals(17486, data.partition().get(12, Integer.class));
        assertEquals(9, data.partition().get(15, Integer.class));
    }

    @Test
    void aPartitionIsWrittenBackAsItWasRead() {
        DataFile data = ContentFiles.dataFile(file(JSON, 0), SPEC);
        String written = ContentFiles.partitionJson(SPEC, data.partition());
        DataFile again = ContentFiles.dataFile(file(written, 0), SPEC);
        assertEquals(written, ContentFiles.partitionJson(SPEC, again.partition()));
        assertEquals(ContentFiles.partitionJson(SPEC, data.partition()), written);
    }

    @Test
    void aDeleteFileTakesTheSamePartition() {
        DeleteFile deletes = ContentFiles.positionDeleteFile(file(JSON, 1), SPEC);
        DataFile data = ContentFiles.dataFile(file(JSON, 0), SPEC);
        assertEquals(ContentFiles.partitionJson(SPEC, data.partition()),
                ContentFiles.partitionJson(SPEC, deletes.partition()));
    }

    @Test
    void aNullIsANull() {
        String json = JSON.replace("\"s\":\"iceberg\"", "\"s\":null");
        assertNull(ContentFiles.dataFile(file(json, 0), SPEC).partition().get(2, CharSequence.class));
    }

    @Test
    void aValueOfAnotherTypeOrAMissingFieldIsRefused() {
        assertThrows(AgentException.class, () -> ContentFiles.dataFile(
                file(JSON.replace("\"ts\":\"2017-11-16T22:31:08.000001\"", "\"ts\":\"yesterday\""), 0),
                SPEC));
        assertThrows(AgentException.class, () -> ContentFiles.dataFile(
                file(JSON.replace("\"o\":true,", ""), 0), SPEC));
        assertThrows(AgentException.class, () -> ContentFiles.dataFile(
                file(JSON.replace("{", "{\"nope\":1,"), 0), SPEC));
    }

    /*
     * A file reported without a format or a content is refused, not taken for
     * a Parquet data file: a position delete file committed as data would add
     * its (path, pos) rows to the table.
     */
    @Test
    void aFileWithoutFormatOrContentIsRefused() {
        FileMeta noContent = file(JSON, 0).toBuilder().clearContent().build();
        AgentException e = assertThrows(AgentException.class, () -> ContentFiles.dataFile(noContent, SPEC));
        assertTrue(e.getMessage().contains("FILE_CONTENT_UNSPECIFIED"), e.getMessage());
        assertThrows(AgentException.class, () -> ContentFiles.positionDeleteFile(noContent, SPEC));
        FileMeta noFormat = file(JSON, 0).toBuilder().clearFormat().build();
        assertThrows(AgentException.class, () -> ContentFiles.dataFile(noFormat, SPEC));
        assertThrows(AgentException.class, () -> ContentFiles.dataFile(
                file(JSON, 0).toBuilder().setContent(FileContent.FILE_CONTENT_EQUALITY_DELETES).build(), SPEC));
    }

    /* Reported column statistics go into the manifest entry as Iceberg's metrics. */
    @Test
    void columnStatisticsBecomeTheFilesMetrics() {
        ByteBuffer low = Conversions.toByteBuffer(Types.LongType.get(), 5L);
        ByteBuffer high = Conversions.toByteBuffer(Types.LongType.get(), 1L << 60);
        FileMeta file = file(JSON, 0).toBuilder().setRecordCount(7)
                .addColumnStats(ColumnStats.newBuilder().setFieldId(2).setValueCount(7).setNullValueCount(1)
                        .setLowerBound(com.google.protobuf.ByteString.copyFrom(low.duplicate()))
                        .setUpperBound(com.google.protobuf.ByteString.copyFrom(high.duplicate())))
                .addColumnStats(ColumnStats.newBuilder().setFieldId(11).setNanValueCount(2))
                .build();
        DataFile data = ContentFiles.dataFile(file, SPEC);
        assertEquals(7L, data.recordCount());
        assertEquals(7L, data.valueCounts().get(2));
        assertEquals(1L, data.nullValueCounts().get(2));
        assertEquals(2L, data.nanValueCounts().get(11));
        assertEquals(1L << 60, (long) Conversions.fromByteBuffer(Types.LongType.get(), data.upperBounds().get(2)),
                "a 64-bit bound survives exactly");
        assertNull(data.valueCounts().get(11), "a count not reported stays unknown");
        assertThrows(AgentException.class, () -> ContentFiles.dataFile(file.toBuilder()
                .addColumnStats(ColumnStats.newBuilder().setFieldId(2)).build(), SPEC));
    }

    /* A file names its spec, which the table must have; none means the current one. */
    @Test
    void aFilesSpecIsTheOneItNames() {
        java.util.Map<Integer, PartitionSpec> specs = java.util.Map.of(SPEC.specId(), SPEC);
        PartitionSpec current = PartitionSpec.unpartitioned();
        assertEquals(current, ContentFiles.specFor(specs, current, file(JSON, 0)));
        assertEquals(SPEC, ContentFiles.specFor(specs, current,
                file(JSON, 0).toBuilder().setSpecId(SPEC.specId()).build()));
        assertThrows(AgentException.class, () -> ContentFiles.specFor(specs, current,
                file(JSON, 0).toBuilder().setSpecId(SPEC.specId() + 7).build()));
    }

    @Test
    void negativeSizesDuplicateKeysAndDecimalOverflowAreRefused() {
        assertThrows(AgentException.class, () -> ContentFiles.dataFile(
                file(JSON, 0).toBuilder().setFileSize(-1).build(), SPEC));
        assertThrows(AgentException.class, () -> ContentFiles.dataFile(
                file(JSON, 0).toBuilder().setRecordCount(-1).build(), SPEC));
        assertThrows(AgentException.class, () -> ContentFiles.dataFile(
                file(JSON.replace("\"i\":34,", "\"i\":34,\"i\":35,"), 0), SPEC));
        assertThrows(AgentException.class, () -> ContentFiles.dataFile(
                file(JSON.replace("\"n\":\"14.20\"", "\"n\":\"-100000000.00\""), 0), SPEC));
        // Whitespace-padded empty object is accepted for unpartitioned specs.
        ContentFiles.dataFile(file("{ }", 0), PartitionSpec.unpartitioned());
    }
}
