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
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.io.CloseableIterable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Bin-packing of a snapshot's data files into rewrite groups.
 *
 * Files are grouped within their partition (and spec), in the order the
 * manifests list them, until a group would pass the target size; a group of
 * fewer files than the minimum is not worth rewriting and is left out.  A
 * group carries the delete files that apply to its data files, which a
 * rewrite has to apply and may then drop.
 *
 * A group's id is derived from its files, so planning the same snapshot twice
 * gives the same ids: a client that lost the stream can ask again and match
 * what it already has.
 */
public final class FileGroups {
    private FileGroups() {
    }

    /**
     * One group: its data files, the delete files they need, where they are,
     * and the snapshot it was planned against (null for a table with none).
     */
    public record Group(String groupId, PartitionSpec spec, List<DataFile> dataFiles,
                       List<DeleteFile> deleteFiles, long totalBytes, Long plannedSnapshotId) {
    }

    /** startingSnapshotId null plans against the current snapshot. */
    static List<Group> plan(Table table, Long startingSnapshotId, long targetSizeBytes,
                            int minInputFiles) {
        if (targetSizeBytes <= 0 || minInputFiles < 1) {
            throw AgentException.invalidArgument("target_file_size_mb and min_input_files must be"
                    + " positive");
        }
        TableScan scan = table.newScan();
        Long planned = table.currentSnapshot() == null ? null : table.currentSnapshot().snapshotId();
        if (startingSnapshotId != null) {
            IcebergTables.requireSnapshot(table, startingSnapshotId);
            scan = scan.useSnapshot(startingSnapshotId);
            planned = startingSnapshotId;
        }
        Map<String, List<FileScanTask>> byPartition = new LinkedHashMap<>();
        try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
            for (FileScanTask task : tasks) {
                String key = task.file().specId() + ":"
                        + ContentFiles.partitionJson(table.specs().get(task.file().specId()),
                        task.file().partition());
                byPartition.computeIfAbsent(key, ignored -> new ArrayList<>()).add(task);
            }
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }

        List<Group> groups = new ArrayList<>();
        for (List<FileScanTask> partition : byPartition.values()) {
            List<FileScanTask> current = new ArrayList<>();
            long size = 0;
            for (FileScanTask task : partition) {
                long fileSize = task.file().fileSizeInBytes();
                if (!current.isEmpty() && size + fileSize > targetSizeBytes) {
                    add(table, groups, current, size, minInputFiles, planned);
                    current = new ArrayList<>();
                    size = 0;
                }
                current.add(task);
                size += fileSize;
            }
            add(table, groups, current, size, minInputFiles, planned);
        }
        return groups;
    }

    private static void add(Table table, List<Group> groups, List<FileScanTask> tasks, long size,
                            int minInputFiles, Long planned) {
        if (tasks.size() < minInputFiles) {
            return;
        }
        List<DataFile> data = new ArrayList<>();
        Map<String, DeleteFile> deletes = new LinkedHashMap<>();
        Set<String> ids = new LinkedHashSet<>();
        for (FileScanTask task : tasks) {
            data.add(task.file());
            ids.add(task.file().location());
            task.deletes().forEach(d -> deletes.putIfAbsent(d.location(), d));
        }
        String id = UUID.nameUUIDFromBytes(String.join("\u0000", ids).getBytes(StandardCharsets.UTF_8))
                .toString();
        groups.add(new Group(id, table.specs().get(data.get(0).specId()), List.copyOf(data),
                List.copyOf(deletes.values()), size, planned));
    }
}
