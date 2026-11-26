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
import org.apache.iceberg.io.BulkDeletionFailureException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SupportsBulkOperations;
import org.apache.iceberg.io.SupportsPrefixOperations;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The FileIO a request on one table version goes through: the shared one,
 * held to the storage the version's metadata file is on.
 *
 * ResolvingFileIO picks S3 or the local file system by each path's scheme,
 * and a version names its own files.  Taken at its word, an S3 table whose
 * metadata names a file:// manifest list would have the agent open a local
 * file as its operating system user -- telling the caller whether the file
 * is there, and reading anything in it that parses as Avro -- and a local
 * table could send the agent to S3 with the request's credentials.  So each
 * file the agent opens, writes, deletes or lists while serving a request on
 * a version -- manifest lists, manifests, data and delete files, statistics
 * files, earlier metadata files -- has to be on the same kind of storage
 * (Locations.Family) as the version's metadata file, and any other is
 * refused with INVALID_ARGUMENT before it is reached.  The bucket is not
 * held: a version may read the files of another bucket.
 *
 * One is made for each request, where it takes its FileIO lease
 * (IcebergTables), and is the FileIO the request's Iceberg table has, so
 * that Iceberg's own reads -- planning, on its worker threads, and the
 * manifest readers -- go through it, as TablePurge does.  It holds no state
 * of its own past the family.  Closing it leaves the shared FileIO open: the
 * lease returns that.
 */
final class VersionFileIO implements SupportsPrefixOperations, SupportsBulkOperations {
    private static final long serialVersionUID = 1L;

    private final FileIO io;
    private final String metadataLocation;
    private final Locations.Family family;

    private VersionFileIO(FileIO io, String metadataLocation, Locations.Family family) {
        this.io = io;
        this.metadataLocation = metadataLocation;
        this.family = family;
    }

    /**
     * The view of {@code io} for the version at {@code metadataLocation}.
     * {@code io} is the request's ResolvingFileIO, which lists and deletes in
     * bulk.
     */
    static VersionFileIO of(FileIO io, String metadataLocation) {
        if (!(io instanceof SupportsPrefixOperations) || !(io instanceof SupportsBulkOperations)) {
            throw new IllegalArgumentException("a table's FileIO lists and deletes in bulk; "
                    + io.getClass().getName() + " does not");
        }
        return new VersionFileIO(io, metadataLocation, Locations.place(metadataLocation).family());
    }

    @Override
    public InputFile newInputFile(String path) {
        return io.newInputFile(held(path));
    }

    @Override
    public InputFile newInputFile(String path, long length) {
        return io.newInputFile(held(path), length);
    }

    @Override
    public OutputFile newOutputFile(String path) {
        return io.newOutputFile(held(path));
    }

    @Override
    public void deleteFile(String path) {
        io.deleteFile(held(path));
    }

    /* Every path is checked before any is deleted: one refused refuses the lot. */
    @Override
    public void deleteFiles(Iterable<String> paths) throws BulkDeletionFailureException {
        List<String> checked = new ArrayList<>();
        for (String path : paths) {
            checked.add(held(path));
        }
        ((SupportsBulkOperations) io).deleteFiles(checked);
    }

    @Override
    public Iterable<FileInfo> listPrefix(String prefix) {
        return ((SupportsPrefixOperations) io).listPrefix(held(prefix));
    }

    @Override
    public void deletePrefix(String prefix) {
        ((SupportsPrefixOperations) io).deletePrefix(held(prefix));
    }

    /** The shared FileIO's: what the request configured, credentials included; never logged. */
    @Override
    public Map<String, String> properties() {
        return io.properties();
    }

    @Override
    public void initialize(Map<String, String> ignored) {
        // A view of a FileIO that is already set up.
    }

    @Override
    public void close() {
        // The shared FileIO is the lease's to return, not this view's to close.
    }

    /* The path, if it is on the version's kind of storage; INVALID_ARGUMENT otherwise. */
    private String held(String path) {
        Locations.Family other = Locations.place(path).family();
        if (other != family) {
            throw AgentException.invalidArgument("the table at " + Locations.redact(metadataLocation)
                    + " references " + (other == Locations.Family.LOCAL ? "a local file " : "an S3 file ")
                    + Locations.redact(path) + "; a table's files have to be on the storage its"
                    + " metadata is on");
        }
        return path;
    }
}
