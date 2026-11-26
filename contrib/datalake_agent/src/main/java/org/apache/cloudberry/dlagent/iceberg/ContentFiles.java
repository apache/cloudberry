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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.cloudberry.dlagent.error.AgentException;
import org.apache.cloudberry.dlagent.proto.BusinessErrorCode;
import org.apache.cloudberry.dlagent.proto.ColumnStats;
import org.apache.cloudberry.dlagent.proto.FileContent;
import org.apache.cloudberry.dlagent.proto.FileMeta;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.SingleValueParser;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Between the contract's FileMeta and Iceberg's content files.
 *
 * A file's partition travels as partition_json: a JSON object from each
 * partition field's name to its value in Iceberg's single-value JSON
 * serialization (SingleValueParser) for the field's result type -- a date as
 * "2017-11-16", a timestamp as "2017-11-16T22:31:08.000001", binary as hex,
 * a decimal as "14.20", a bucket or a year as a number.  That is a form both
 * sides can read without sharing code, and one that every result type has,
 * which the partition strings of DataFiles.Builder are not: those cannot say
 * a timestamp or a time at all, and read binary as the bytes of the text.
 * Empty is an unpartitioned file.
 *
 * Its format and content are the contract's enums, in which no kind is the
 * zero value: a file reported without one is refused rather than taken for a
 * Parquet data file.
 */
final class ContentFiles {
    private ContentFiles() {
    }

    /*
     * The spec a reported file's partition is in: the one it names, which the
     * table must have, or the table's current one.
     */
    static PartitionSpec specFor(Table table, FileMeta file) {
        return specFor(table.specs(), table.spec(), file);
    }

    static PartitionSpec specFor(Map<Integer, PartitionSpec> specs, PartitionSpec current, FileMeta file) {
        if (!file.hasSpecId()) {
            return current;
        }
        PartitionSpec spec = specs.get(file.getSpecId());
        if (spec == null) {
            throw AgentException.invalidArgument("\"" + Locations.redact(file.getPath()) + "\" is in partition spec "
                    + file.getSpecId() + ", which the table does not have");
        }
        return spec;
    }

    static DataFile dataFile(FileMeta file, PartitionSpec spec) {
        if (file.getContent() != FileContent.FILE_CONTENT_DATA) {
            throw AgentException.invalidArgument("\"" + Locations.redact(file.getPath())
                    + "\" is reported as a data file but its content is " + file.getContent());
        }
        requireNonNegativeSizes(file);
        DataFiles.Builder builder = DataFiles.builder(spec)
                .withPath(requirePath(file))
                .withFormat(format(file))
                .withFileSizeInBytes(file.getFileSize())
                .withRecordCount(file.getRecordCount());
        if (file.getColumnStatsCount() > 0) {
            builder.withMetrics(metrics(file));
        }
        StructLike partition = partition(file, spec);
        if (partition != null) {
            builder.withPartition(partition);
        }
        try {
            return builder.build();
        } catch (IllegalArgumentException invalid) {
            throw AgentException.invalidArgument("invalid data file \"" + Locations.redact(file.getPath())
                    + "\": " + invalid.getMessage());
        }
    }

    /* Writes produce position deletes only; equality deletes come from other engines. */
    static DeleteFile positionDeleteFile(FileMeta file, PartitionSpec spec) {
        if (file.getContent() != FileContent.FILE_CONTENT_POSITION_DELETES) {
            throw AgentException.invalidArgument("\"" + Locations.redact(file.getPath())
                    + "\" is reported as a delete file but its content is " + file.getContent()
                    + "; only position deletes are written");
        }
        requireNonNegativeSizes(file);
        FileMetadata.Builder builder = FileMetadata.deleteFileBuilder(spec)
                .ofPositionDeletes()
                .withPath(requirePath(file))
                .withFormat(format(file))
                .withFileSizeInBytes(file.getFileSize())
                .withRecordCount(file.getRecordCount());
        if (file.getColumnStatsCount() > 0) {
            builder.withMetrics(metrics(file));
        }
        StructLike partition = partition(file, spec);
        if (partition != null) {
            builder.withPartition(partition);
        }
        try {
            return builder.build();
        } catch (IllegalArgumentException invalid) {
            throw AgentException.invalidArgument("invalid delete file \"" + Locations.redact(file.getPath())
                    + "\": " + invalid.getMessage());
        }
    }

    private static void requireNonNegativeSizes(FileMeta file) {
        if (file.getFileSize() < 0) {
            throw AgentException.invalidArgument("\"" + Locations.redact(file.getPath())
                    + "\" has a negative file_size: " + file.getFileSize());
        }
        if (file.getRecordCount() < 0) {
            throw AgentException.invalidArgument("\"" + Locations.redact(file.getPath())
                    + "\" has a negative record_count: " + file.getRecordCount());
        }
    }

    static FileMeta fileMeta(ContentFile<?> file, PartitionSpec spec) {
        return FileMeta.newBuilder()
                .setPath(file.location())
                .setFormat(format(file.format()))
                .setFileSize(file.fileSizeInBytes())
                .setRecordCount(file.recordCount())
                .setContent(content(file.content()))
                .setPartitionJson(partitionJson(spec, file.partition()))
                .setSpecId(file.specId())
                .build();
    }

    static org.apache.cloudberry.dlagent.proto.FileFormat format(FileFormat format) {
        return switch (format) {
            case PARQUET -> org.apache.cloudberry.dlagent.proto.FileFormat.FILE_FORMAT_PARQUET;
            case ORC -> org.apache.cloudberry.dlagent.proto.FileFormat.FILE_FORMAT_ORC;
            case AVRO -> org.apache.cloudberry.dlagent.proto.FileFormat.FILE_FORMAT_AVRO;
            case PUFFIN -> throw deletionVectors();
            default -> throw new IllegalStateException("a table file in format " + format
                    + ", which the contract has no name for");
        };
    }

    /*
     * A Puffin delete file is a deletion vector, format version 3's position
     * deletes, which no reader of the contract applies yet.  A plan that met
     * one is UNIMPLEMENTED, rather than a plan without those deletes -- whose
     * reader, or rewrite, would bring the deleted rows back.
     */
    static void requireNoDeletionVector(DeleteFile file) {
        if (file.format() == FileFormat.PUFFIN) {
            throw deletionVectors();
        }
    }

    private static AgentException deletionVectors() {
        return new AgentException(AgentException.Code.UNIMPLEMENTED, BusinessErrorCode.BUSINESS_ERROR_UNSPECIFIED,
                "the table has deletion vectors (Iceberg format version 3), which are not supported");
    }

    static FileContent content(org.apache.iceberg.FileContent content) {
        return switch (content) {
            case DATA -> FileContent.FILE_CONTENT_DATA;
            case POSITION_DELETES -> FileContent.FILE_CONTENT_POSITION_DELETES;
            case EQUALITY_DELETES -> FileContent.FILE_CONTENT_EQUALITY_DELETES;
            default -> throw new IllegalStateException("unsupported Iceberg file content " + content);
        };
    }

    /*
     * The column statistics a writer reported, as the file's manifest entry
     * keeps them.  Column sizes are not part of the contract and stay unset.
     */
    private static Metrics metrics(FileMeta file) {
        Map<Integer, Long> values = new HashMap<>();
        Map<Integer, Long> nulls = new HashMap<>();
        Map<Integer, Long> nans = new HashMap<>();
        Map<Integer, ByteBuffer> lower = new HashMap<>();
        Map<Integer, ByteBuffer> upper = new HashMap<>();
        Set<Integer> seen = new HashSet<>();
        for (ColumnStats column : file.getColumnStatsList()) {
            int id = column.getFieldId();
            if (!seen.add(id)) {
                throw AgentException.invalidArgument("\"" + Locations.redact(file.getPath())
                        + "\" reports statistics for field " + id + " twice");
            }
            if (column.hasValueCount()) {
                values.put(id, column.getValueCount());
            }
            if (column.hasNullValueCount()) {
                nulls.put(id, column.getNullValueCount());
            }
            if (column.hasNanValueCount()) {
                nans.put(id, column.getNanValueCount());
            }
            if (column.hasLowerBound()) {
                lower.put(id, column.getLowerBound().asReadOnlyByteBuffer());
            }
            if (column.hasUpperBound()) {
                upper.put(id, column.getUpperBound().asReadOnlyByteBuffer());
            }
        }
        return new Metrics(file.getRecordCount(), null, values, nulls, nans, lower, upper);
    }

    /** {"field": value, ...} in spec order, or "" for an unpartitioned spec. */
    static String partitionJson(PartitionSpec spec, StructLike partition) {
        if (spec == null || spec.isUnpartitioned() || partition == null) {
            return "";
        }
        ObjectNode node = StructJson.mapper().createObjectNode();
        List<PartitionField> fields = spec.fields();
        List<Types.NestedField> types = spec.partitionType().fields();
        Class<?>[] javaClasses = spec.javaClasses();
        for (int i = 0; i < fields.size(); i++) {
            Object value = partition.get(i, javaClasses[i]);
            String name = fields.get(i).name();
            if (value == null) {
                node.putNull(name);
            } else {
                node.set(name, SingleValueParser.toJson(types.get(i).type(), value)
                        .transform(StructJson::readTree));
            }
        }
        return node.toString();
    }

    /*
     * The file's partition, a value per field in spec order; null for an
     * unpartitioned spec.  A partitioned table needs every field, and a value
     * of the field's result type.
     */
    private static StructLike partition(FileMeta file, PartitionSpec spec) {
        String json = file.getPartitionJson();
        if (spec.isUnpartitioned()) {
            if (json.isBlank()) {
                return null;
            }
            JsonNode empty = parsePartitionJson(json, file.getPath());
            if (!empty.isObject() || empty.size() > 0) {
                throw AgentException.invalidArgument("\"" + Locations.redact(file.getPath())
                        + "\" has a partition but the table is not partitioned");
            }
            return null;
        }
        if (json.isBlank()) {
            throw AgentException.invalidArgument("\"" + Locations.redact(file.getPath())
                    + "\" has no partition_json but the table is partitioned");
        }
        JsonNode node = parsePartitionJson(json, file.getPath());
        if (!node.isObject()) {
            throw AgentException.invalidArgument("the partition_json of \"" + Locations.redact(file.getPath())
                    + "\" is not a JSON object");
        }
        List<PartitionField> fields = spec.fields();
        List<Types.NestedField> types = spec.partitionType().fields();
        Object[] values = new Object[fields.size()];
        for (int i = 0; i < fields.size(); i++) {
            String name = fields.get(i).name();
            JsonNode value = node.get(name);
            if (value == null) {
                throw AgentException.invalidArgument("the partition_json of \"" + Locations.redact(file.getPath())
                        + "\" has no value for partition field \"" + name + "\"");
            }
            try {
                Type fieldType = types.get(i).type();
                Object parsed = value.isNull() ? null : SingleValueParser.fromJson(fieldType, value);
                if (parsed instanceof BigDecimal decimal && fieldType instanceof Types.DecimalType decType
                        && decimal.precision() > decType.precision()) {
                    throw AgentException.invalidArgument("the partition_json of \"" + Locations.redact(file.getPath())
                            + "\" has a decimal value for \"" + name + "\" whose precision ("
                            + decimal.precision() + ") exceeds " + decType);
                }
                values[i] = parsed;
            } catch (AgentException error) {
                throw error;
            } catch (RuntimeException error) {
                throw AgentException.invalidArgument("the partition_json of \"" + Locations.redact(file.getPath())
                        + "\" has a value for \"" + name + "\" that is not a "
                        + types.get(i).type() + ": " + error.getMessage());
            }
        }
        for (Iterator<String> names = node.fieldNames(); names.hasNext(); ) {
            String name = names.next();
            if (fields.stream().noneMatch(f -> f.name().equals(name))) {
                throw AgentException.invalidArgument("the partition_json of \"" + Locations.redact(file.getPath())
                        + "\" names \"" + name + "\", which is not a partition field");
            }
        }
        return new Values(values);
    }

    private static JsonNode parsePartitionJson(String json, String path) {
        try {
            return StructJson.readStrictTree(json);
        } catch (Exception error) {
            throw AgentException.invalidArgument("the partition_json of \"" + Locations.redact(path)
                    + "\" is not valid JSON: " + error.getMessage());
        }
    }

    /* A partition as the builders take one: the values, in spec order. */
    private record Values(Object[] values) implements StructLike {
        @Override
        public int size() {
            return values.length;
        }

        @Override
        public <T> T get(int pos, Class<T> javaClass) {
            return javaClass.cast(values[pos]);
        }

        @Override
        public <T> void set(int pos, T value) {
            throw new UnsupportedOperationException("a reported partition is read only");
        }
    }

    private static String requirePath(FileMeta file) {
        if (file.getPath().isBlank()) {
            throw AgentException.invalidArgument("a reported file has no path");
        }
        return file.getPath();
    }

    private static FileFormat format(FileMeta file) {
        return switch (file.getFormat()) {
            case FILE_FORMAT_PARQUET -> FileFormat.PARQUET;
            case FILE_FORMAT_ORC -> FileFormat.ORC;
            case FILE_FORMAT_AVRO -> FileFormat.AVRO;
            default -> throw AgentException.invalidArgument("\"" + Locations.redact(file.getPath())
                    + "\" is reported without a file format");
        };
    }
}
