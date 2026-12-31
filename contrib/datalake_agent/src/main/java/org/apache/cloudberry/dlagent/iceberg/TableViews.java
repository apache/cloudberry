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

import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import org.apache.cloudberry.dlagent.error.AgentException;
import org.apache.cloudberry.dlagent.iceberg.TableViewKeys.Metadata;
import org.apache.cloudberry.dlagent.iceberg.TableViewKeys.Staged;
import org.apache.cloudberry.dlagent.iceberg.TableViewKeys.Statistics;
import org.apache.cloudberry.dlagent.proto.FileGroup;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.SortOrderParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;

import java.util.List;

/**
 * How a table version, a snapshot and a rewrite group are shown in responses,
 * and how Iceberg's JSON Schema, PartitionSpec and SortOrder are parsed from
 * requests.
 *
 * The response messages carry what a client branches on in typed fields --
 * snapshot ids, sequence numbers, the metadata location, the UUID -- and the
 * rest in a table_metadata Struct, for display and for the parts of the
 * client that read schemas.  A Struct holds numbers as doubles, exact only up
 * to 2^53, so a 64-bit integer -- a snapshot id, a record count, a byte count
 * -- appears in it only as its decimal string, and the schema and partition
 * spec as Iceberg's JSON text.
 */
public final class TableViews {
    private TableViews() {
    }

    /** The schema a CreateTable asks for; an empty JSON string means a zero-column schema. */
    public static Schema schema(org.apache.cloudberry.dlagent.proto.Schema proto) {
        if (proto.getJson().isEmpty()) {
            return new Schema(List.of());
        }
        try {
            return SchemaParser.fromJson(proto.getJson());
        } catch (Exception error) {
            throw AgentException.invalidArgument("the schema is not an Iceberg schema: "
                    + error.getMessage());
        }
    }

    /** Unpartitioned when the request sends none. */
    public static PartitionSpec partitionSpec(Schema schema,
                                              org.apache.cloudberry.dlagent.proto.PartitionSpec proto) {
        if (proto.getJson().isEmpty()) {
            return PartitionSpec.unpartitioned();
        }
        try {
            return PartitionSpecParser.fromJson(schema, proto.getJson());
        } catch (Exception error) {
            throw AgentException.invalidArgument("the partition spec is not valid for the schema: "
                    + error.getMessage());
        }
    }

    /** Unsorted when the request sends none. */
    public static SortOrder sortOrder(Schema schema, org.apache.cloudberry.dlagent.proto.SortOrder proto) {
        if (proto.getJson().isEmpty()) {
            return SortOrder.unsorted();
        }
        try {
            return SortOrderParser.fromJson(schema, proto.getJson());
        } catch (Exception error) {
            throw AgentException.invalidArgument("the sort order is not valid for the schema: "
                    + error.getMessage());
        }
    }

    /** Iceberg's schema JSON, as the contract's Schema carries it. */
    public static org.apache.cloudberry.dlagent.proto.Schema schema(Schema schema) {
        return org.apache.cloudberry.dlagent.proto.Schema.newBuilder()
                .setJson(SchemaParser.toJson(schema))
                .build();
    }

    public static TableMetadata metadata(Table table) {
        return ((HasTableOperations) table).operations().current();
    }

    public static Struct metadata(String name, String metadataLocation, TableMetadata metadata) {
        Struct.Builder result = Struct.newBuilder()
                .putFields(Metadata.NAME, string(name))
                .putFields(Metadata.LOCATION, string(metadata.location()))
                .putFields(Metadata.METADATA_LOCATION, string(metadataLocation))
                .putFields(Metadata.TABLE_UUID, string(metadata.uuid()))
                .putFields(Metadata.FORMAT_VERSION, number(metadata.formatVersion()))
                .putFields(Metadata.SCHEMA, string(SchemaParser.toJson(metadata.schema())))
                .putFields(Metadata.PARTITION_SPEC, string(PartitionSpecParser.toJson(metadata.spec())));
        Struct.Builder properties = Struct.newBuilder();
        metadata.properties().forEach((k, v) -> properties.putFields(k, string(v)));
        result.putFields(Metadata.PROPERTIES, Value.newBuilder().setStructValue(properties).build());
        Snapshot snapshot = metadata.currentSnapshot();
        if (snapshot != null) {
            result.putFields(Metadata.SNAPSHOT_SUMMARY, Value.newBuilder()
                    .setStructValue(summary(snapshot)).build());
        }
        return result.build();
    }

    /**
     * What Append and Update answer with besides the staged file's location.
     * The snapshot id and sequence number are the change's own snapshot's,
     * which for a change already applied is not necessarily the base's
     * current one.
     */
    public static Struct staged(TableAccess access, IcebergTables.Staged staged) {
        Struct.Builder result = metadata(access.name(), staged.metadataLocation(), staged.metadata())
                .toBuilder()
                .putFields(Staged.BASE_METADATA_LOCATION, string(access.metadataLocation()))
                .putFields(Staged.STAGED_METADATA_LOCATION, string(staged.metadataLocation()))
                .putFields(Staged.ALREADY_APPLIED, Value.newBuilder().setBoolValue(staged.alreadyApplied()).build());
        Snapshot snapshot = staged.snapshot();
        if (snapshot != null) {
            result.putFields(Staged.SNAPSHOT_ID, string(Long.toString(snapshot.snapshotId())));
            result.putFields(Staged.SEQUENCE_NUMBER, string(Long.toString(snapshot.sequenceNumber())));
        }
        return result.build();
    }

    /**
     * A snapshot's summary, and its total-records again under record_count,
     * which is what the planner reads: the same decimal string, present only
     * when it is a 64-bit integer.  Empty for a table with no snapshot.
     */
    public static Struct statistics(Snapshot snapshot) {
        if (snapshot == null) {
            return Struct.getDefaultInstance();
        }
        Struct.Builder result = summary(snapshot).toBuilder();
        String total = snapshot.summary().get(SnapshotSummary.TOTAL_RECORDS_PROP);
        if (total != null) {
            try {
                result.putFields(Statistics.RECORD_COUNT, string(Long.toString(Long.parseLong(total))));
            } catch (NumberFormatException written) {
                // A summary another engine wrote badly; its text is above.
            }
        }
        return result.build();
    }

    public static FileGroup fileGroup(FileGroups.Group group) {
        FileGroup.Builder message = FileGroup.newBuilder().setGroupId(group.groupId());
        if (group.plannedSnapshotId() != null) {
            message.setPlannedSnapshotId(group.plannedSnapshotId());
        }
        for (DataFile file : group.dataFiles()) {
            message.addDataFiles(ContentFiles.fileMeta(file, group.spec()));
        }
        for (DeleteFile file : group.deleteFiles()) {
            message.addDeleteFiles(file.location());
        }
        DataFile first = group.dataFiles().get(0);
        message.setAttributes(Struct.newBuilder()
                .putFields(TableViewKeys.FileGroup.SPEC_ID, number(first.specId()))
                .putFields(TableViewKeys.FileGroup.PARTITION_JSON, string(ContentFiles.partitionJson(group.spec(), first.partition())))
                .putFields(TableViewKeys.FileGroup.TOTAL_BYTES, string(Long.toString(group.totalBytes())))
                .putFields(TableViewKeys.FileGroup.DATA_FILE_COUNT, number(group.dataFiles().size()))
                .putFields(TableViewKeys.FileGroup.DELETE_FILE_COUNT, number(group.deleteFiles().size())));
        return message.build();
    }

    private static Struct summary(Snapshot snapshot) {
        Struct.Builder summary = Struct.newBuilder();
        snapshot.summary().forEach((k, v) -> summary.putFields(k, string(v)));
        return summary.build();
    }

    private static Value string(String value) {
        return Value.newBuilder().setStringValue(value == null ? "" : value).build();
    }

    /* An int only: a Struct number is a double, and a 64-bit integer goes as its decimal string. */
    private static Value number(int value) {
        return Value.newBuilder().setNumberValue(value).build();
    }
}
