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

/**
 * The field names of the Structs the agent answers with, in one place.
 *
 * {@link Metadata} for table_metadata, which every response about a table
 * version carries; {@link Staged} for what Append and Update add to it;
 * {@link Statistics} for GetStatistics' statistics; {@link FileGroup} for
 * FileGroup.attributes.  They are the wire contract: a client reads them by
 * name, so renaming one breaks it.
 */
public final class TableViewKeys {
    private TableViewKeys() {
    }

    /** table_metadata: a table version. */
    public static final class Metadata {
        public static final String NAME = "name";
        public static final String LOCATION = "location";
        public static final String METADATA_LOCATION = "metadata_location";
        public static final String TABLE_UUID = "table_uuid";
        public static final String FORMAT_VERSION = "format_version";
        /** Iceberg's JSON text. */
        public static final String SCHEMA = "schema";
        /** Iceberg's JSON text. */
        public static final String PARTITION_SPEC = "partition_spec";
        public static final String PROPERTIES = "properties";
        /** The current snapshot's summary, when there is one. */
        public static final String SNAPSHOT_SUMMARY = "snapshot_summary";

        private Metadata() {
        }
    }

    /** table_metadata of a staged write, in addition to {@link Metadata}. */
    public static final class Staged {
        public static final String BASE_METADATA_LOCATION = "base_metadata_location";
        public static final String STAGED_METADATA_LOCATION = "staged_metadata_location";
        public static final String ALREADY_APPLIED = "already_applied";
        /** As text: a Struct number is a double, which cannot hold every id. */
        public static final String SNAPSHOT_ID = "snapshot_id";
        /** As text, for the same reason. */
        public static final String SEQUENCE_NUMBER = "sequence_number";

        private Staged() {
        }
    }

    /** GetStatistics: the snapshot summary, and this. */
    public static final class Statistics {
        /**
         * The summary's total-records, checked to be a 64-bit integer: what
         * the planner reads.  As text, as a snapshot id is.
         */
        public static final String RECORD_COUNT = "record_count";

        private Statistics() {
        }
    }

    /** FileGroup.attributes. */
    public static final class FileGroup {
        public static final String SPEC_ID = "spec_id";
        public static final String PARTITION_JSON = "partition_json";
        /** As text: a 64-bit integer. */
        public static final String TOTAL_BYTES = "total_bytes";
        public static final String DATA_FILE_COUNT = "data_file_count";
        public static final String DELETE_FILE_COUNT = "delete_file_count";

        private FileGroup() {
        }
    }
}
