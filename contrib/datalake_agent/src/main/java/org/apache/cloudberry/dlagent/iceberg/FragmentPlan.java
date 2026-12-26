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
import org.apache.cloudberry.dlagent.proto.DeleteFileRef;
import org.apache.cloudberry.dlagent.proto.FilterExpr;
import org.apache.cloudberry.dlagent.proto.Fragment;
import org.apache.cloudberry.dlagent.proto.FragmentBatch;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;

import java.io.IOException;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.NoSuchElementException;

/**
 * A scan of one table version, planned into fragments a batch at a time.
 *
 * A fragment is a data file, or a split of one: when split offsets were
 * recorded (such as Parquet row group offsets), Iceberg splits at those
 * boundaries, and otherwise splits by target size so segments can share a
 * large file.  Each batch lists every delete file its fragments need once,
 * in its delete pool.
 *
 * The plan reads manifests only as fast as batches are taken, and holds the
 * table's FileIO lease and Iceberg's manifest iterators until it is closed.
 */
public final class FragmentPlan implements Iterator<FragmentBatch>, AutoCloseable {
    /** Bumped only with fragment.proto; the reader refuses a version it does not know. */
    public static final int CONTRACT_VERSION = 1;

    private final FilterExpr requestFilter;
    private final FilterExprs filters;
    private final Schema schema;
    private final Map<Integer, PartitionSpec> specs;
    private final long splitSize;
    private final int batchSize;
    private final FileIOCache.Lease lease;
    private final CloseableIterable<FileScanTask> tasks;
    private final CloseableIterator<FileScanTask> files;
    private Iterator<FileScanTask> splits = Collections.emptyIterator();
    private final String location;
    private boolean closed;

    FragmentPlan(Table table, FilterExpr filter, FilterExprs filters, long splitSize, int batchSize,
                 FileIOCache.Lease lease, String location) {
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive: " + batchSize);
        }
        this.requestFilter = filter;
        this.filters = filters;
        this.schema = table.schema();
        this.specs = table.specs();
        this.splitSize = splitSize;
        this.batchSize = batchSize;
        this.lease = lease;
        this.location = location;
        TableScan scan = table.newScan();
        if (filter != null) {
            try {
                scan = scan.filter(filters.fromProto(filter, schema));
            } catch (ValidationException | IllegalArgumentException invalid) {
                throw AgentException.invalidArgument("invalid filter expression: " + invalid.getMessage());
            }
        }
        this.tasks = scan.planFiles();
        this.files = tasks.iterator();
    }

    /** Whether another batch follows.  Reading ahead to find out may read a manifest. */
    @Override
    public boolean hasNext() {
        try {
            return !closed && (splits.hasNext() || nextFile());
        } catch (RuntimeException error) {
            throw IcebergFailures.translate(error, location);
        }
    }

    @Override
    public FragmentBatch next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        try {
            FragmentBatch.Builder batch = FragmentBatch.newBuilder().setContractVersion(CONTRACT_VERSION);
            Map<String, Integer> pool = new LinkedHashMap<>();
            while (batch.getFragmentsCount() < batchSize && (splits.hasNext() || nextFile())) {
                batch.addFragments(fragment(splits.next(), batch, pool));
            }
            return batch.build();
        } catch (RuntimeException error) {
            throw IcebergFailures.translate(error, location);
        }
    }

    /*
     * Moves to the next data file that the filter does not rule out, and
     * splits it.  False at the end of the plan.
     */
    private boolean nextFile() {
        while (files.hasNext()) {
            FileScanTask task = files.next();
            if (requestFilter != null && task.residual().op() == Expression.Operation.FALSE) {
                continue;
            }
            splits = task.split(splitSize).iterator();
            if (splits.hasNext()) {
                return true;
            }
        }
        return false;
    }

    private Fragment fragment(FileScanTask task, FragmentBatch.Builder batch, Map<String, Integer> pool) {
        DataFile file = task.file();
        Fragment.Builder fragment = Fragment.newBuilder()
                .setDataFilePath(file.location())
                .setFormat(ContentFiles.format(file.format()))
                .setFileSize(file.fileSizeInBytes())
                .setRecordCount(file.recordCount())
                .setPartitionJson(ContentFiles.partitionJson(specs.get(file.specId()), file.partition()))
                .setSpecId(file.specId())
                .setDataSequenceNumber(orZero(file.dataSequenceNumber()))
                .setFileSequenceNumber(orZero(file.fileSequenceNumber()))
                .setSplitStart(task.start())
                .setSplitLength(task.length());
        /*
         * Which segment reads it is the dispatcher's choice, made after
         * planning, so assigned_segment stays absent.
         */
        FilterExpr residual = residual(task);
        if (residual != null) {
            fragment.setResidual(residual);
        }
        for (DeleteFile delete : task.deletes()) {
            String path = delete.location();
            Integer index = pool.get(path);
            if (index == null) {
                index = pool.size();
                pool.put(path, index);
                DeleteFileRef.Builder ref = DeleteFileRef.newBuilder()
                        .setPath(path)
                        .setContent(ContentFiles.content(delete.content()))
                        .setRecordCount(delete.recordCount())
                        .setDataSequenceNumber(orZero(delete.dataSequenceNumber()))
                        .setFormat(ContentFiles.format(delete.format()));
                if (delete.equalityFieldIds() != null) {
                    for (Integer id : delete.equalityFieldIds()) {
                        ref.addEqualityIds(id);
                        String name = schema.findColumnName(id);
                        ref.addEqColumnNames(name == null ? "" : name);
                    }
                }
                batch.addDeletePool(ref);
            }
            fragment.addDeleteIndexes(index);
        }
        return fragment.build();
    }

    /*
     * What of the filter the file's partition values did not settle
     * (Iceberg's ResidualEvaluator).  None when the request sent no filter or
     * the residual is "true".  A residual that has no FilterExpr spelling
     * falls back to the whole request filter: the client rechecks whatever it
     * is given, so too much is only slower.
     */
    private FilterExpr residual(FileScanTask task) {
        if (requestFilter == null || task.residual().op() == Expression.Operation.TRUE) {
            return null;
        }
        try {
            return filters.toProto(task.residual(), schema);
        } catch (RuntimeException unrepresentable) {
            return requestFilter;
        }
    }

    private static long orZero(Long value) {
        return value == null ? 0 : value;
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        try {
            files.close();
            tasks.close();
        } catch (IOException ignored) {
            // Closing manifest readers; nothing is left to report to.
        } finally {
            lease.close();
        }
    }
}
