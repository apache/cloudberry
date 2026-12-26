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
import org.apache.iceberg.Files;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.io.BulkDeletionFailureException;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.io.SupportsBulkOperations;
import org.apache.iceberg.io.SupportsPrefixOperations;

import java.io.BufferedOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

/**
 * A FileIO for file:// locations, without Hadoop.
 *
 * datalake_fdw does not put Builtin tables on file:// volumes, so this serves
 * the agent's own tests and requests made by hand, and nothing in it makes a
 * write durable (see atomicOutput).
 * Iceberg's own file:// FileIO is HadoopFileIO, which would bring Hadoop in
 * for nothing else; Iceberg's Files class already reads and writes local
 * files, so this only adds paths, deletion and listing on top of it.
 */
final class LocalFileIO implements SupportsPrefixOperations, SupportsBulkOperations {
    private static final long serialVersionUID = 1L;

    /*
     * Iceberg's local files report their location as a bare path.  The
     * request's spelling is kept instead: a metadata file records its
     * predecessor and its files by the location they were read and written
     * at, and the caller compares those with the locations it holds.
     */
    @Override
    public InputFile newInputFile(String path) {
        InputFile file = Files.localInput(file(path));
        return new InputFile() {
            @Override
            public long getLength() {
                return file.getLength();
            }

            @Override
            public SeekableInputStream newStream() {
                return file.newStream();
            }

            @Override
            public String location() {
                return path;
            }

            @Override
            public boolean exists() {
                return file.exists();
            }
        };
    }

    @Override
    public OutputFile newOutputFile(String path) {
        Path target = file(path).toPath();
        return new OutputFile() {
            @Override
            public PositionOutputStream create() {
                if (java.nio.file.Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
                    throw new AlreadyExistsException("file already exists: %s", Locations.redact(path));
                }
                return atomicOutput(target, path, true);
            }

            @Override
            public PositionOutputStream createOrOverwrite() {
                return atomicOutput(target, path, false);
            }

            @Override
            public String location() {
                return path;
            }

            @Override
            public InputFile toInputFile() {
                return newInputFile(path);
            }
        };
    }

    /*
     * Writes into a sibling temporary file and publishes on close:
     *  - exclusive=true uses a hard link (atomic EEXIST via link(2)), so
     *    concurrent creators cannot overwrite each other and an agent that
     *    dies mid-write never leaves a truncated file at the target path;
     *  - exclusive=false uses an atomic replace move.
     * That holds when the process dies, not when the machine does: neither
     * the file nor its directory is synced to disk, so after a power loss or
     * an operating system crash a file published here may be missing or
     * incomplete.
     */
    private static PositionOutputStream atomicOutput(Path target, String path, boolean exclusive) {
        try {
            Path parent = target.toAbsolutePath().getParent();
            if (parent == null) {
                throw new RuntimeIOException("local output path has no parent directory: %s",
                        Locations.redact(path));
            }
            java.nio.file.Files.createDirectories(parent);
            Path temp = java.nio.file.Files.createTempFile(parent, ".dlagent-", ".tmp");
            OutputStream out = new BufferedOutputStream(java.nio.file.Files.newOutputStream(temp));
            return new PositionOutputStream() {
                private long pos;
                private boolean failed;
                private boolean closed;

                @Override
                public long getPos() {
                    return pos;
                }

                /*
                 * A write that does not finish, whatever stops it, leaves
                 * the stream failed: close() then publishes nothing rather
                 * than part of a file.
                 */
                @Override
                public void write(int b) throws IOException {
                    boolean done = false;
                    try {
                        out.write(b);
                        pos++;
                        done = true;
                    } finally {
                        if (!done) {
                            failed = true;
                        }
                    }
                }

                @Override
                public void write(byte[] b, int off, int len) throws IOException {
                    boolean done = false;
                    try {
                        out.write(b, off, len);
                        pos += len;
                        done = true;
                    } finally {
                        if (!done) {
                            failed = true;
                        }
                    }
                }

                @Override
                public void flush() throws IOException {
                    boolean done = false;
                    try {
                        out.flush();
                        done = true;
                    } finally {
                        if (!done) {
                            failed = true;
                        }
                    }
                }

                @Override
                public void close() throws IOException {
                    if (closed) {
                        return;
                    }
                    closed = true;
                    try {
                        out.close();
                        if (!failed) {
                            if (exclusive) {
                                try {
                                    java.nio.file.Files.createLink(target, temp);
                                } catch (FileAlreadyExistsException exists) {
                                    throw new AlreadyExistsException(exists, "file already exists: %s",
                                            Locations.redact(path));
                                }
                            } else {
                                java.nio.file.Files.move(temp, target,
                                        StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                            }
                        }
                    } finally {
                        try {
                            java.nio.file.Files.deleteIfExists(temp);
                        } catch (IOException ignored) {
                            // Best-effort cleanup of temp file.
                        }
                    }
                }
            };
        } catch (IOException error) {
            throw new RuntimeIOException(error, "failed to create %s", Locations.redact(path));
        }
    }

    @Override
    public void deleteFile(String path) {
        try {
            java.nio.file.Files.delete(file(path).toPath());
        } catch (NoSuchFileException missing) {
            throw new NotFoundException(missing, "file does not exist: %s", Locations.redact(path));
        } catch (IOException error) {
            throw new RuntimeIOException(error, "failed to delete %s", Locations.redact(path));
        }
    }

    /*
     * One delete after another; a file already gone counts as deleted, as
     * S3's DeleteObjects counts it.  Every path is tried, and the first
     * failure is the cause of the one exception that reports them all.
     */
    @Override
    public void deleteFiles(Iterable<String> paths) throws BulkDeletionFailureException {
        int failed = 0;
        IOException first = null;
        for (String path : paths) {
            try {
                java.nio.file.Files.deleteIfExists(file(path).toPath());
            } catch (IOException error) {
                failed++;
                if (first == null) {
                    first = error;
                }
            }
        }
        if (failed > 0) {
            BulkDeletionFailureException failure = new BulkDeletionFailureException(failed);
            failure.initCause(first);
            throw failure;
        }
    }

    @Override
    public Iterable<FileInfo> listPrefix(String prefix) {
        boolean dirPrefix = prefix.endsWith("/");
        Path root = file(prefix).toPath();
        /*
         * A trailing slash names a directory prefix (e.g. ".../metadata/"):
         * only walk that directory if it exists, and never match sibling names
         * like ".../metadata_old/".  Otherwise match files under the directory
         * itself or entries in its parent starting with the path text.
         */
        Path directory;
        if (dirPrefix) {
            if (!java.nio.file.Files.isDirectory(root)) {
                return List.of();
            }
            directory = root;
        } else {
            directory = java.nio.file.Files.isDirectory(root) ? root : root.getParent();
            if (directory == null || !java.nio.file.Files.isDirectory(directory)) {
                return List.of();
            }
        }
        String wanted = dirPrefix ? root.toString() + File.separator : root.toString();
        List<FileInfo> result = new ArrayList<>();
        try (Stream<Path> walk = java.nio.file.Files.walk(directory)) {
            walk.filter(java.nio.file.Files::isRegularFile)
                    .filter(p -> dirPrefix ? p.startsWith(root) : p.toString().startsWith(wanted))
                    .forEach(p -> {
                        try {
                            BasicFileAttributes attributes = java.nio.file.Files.readAttributes(
                                    p, BasicFileAttributes.class);
                            // The path as it is, as file() takes it: Path.toUri() would encode it.
                            result.add(new FileInfo("file://" + p.toAbsolutePath(), attributes.size(),
                                    attributes.lastModifiedTime().toMillis()));
                        } catch (IOException error) {
                            throw new UncheckedIOException(error);
                        }
                    });
        } catch (IOException | UncheckedIOException error) {
            throw new RuntimeIOException(error instanceof IOException io ? io
                    : ((UncheckedIOException) error).getCause(), "failed to list %s", Locations.redact(prefix));
        }
        return result;
    }

    @Override
    public void deletePrefix(String prefix) {
        Path root = file(prefix).toPath();
        if (!java.nio.file.Files.exists(root)) {
            return;
        }
        try (Stream<Path> walk = java.nio.file.Files.walk(root)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                java.nio.file.Files.deleteIfExists(p);
            }
        } catch (IOException error) {
            throw new RuntimeIOException(error, "failed to delete %s", Locations.redact(prefix));
        }
    }

    /*
     * "file:/a", "file:///a", "FILE:///a" and "/a" all name /a.  What follows
     * "file:" or "file://" is the path as it is, not decoded as a URI's:
     * Iceberg writes a partition value into a directory name encoded --
     * a/b as "c=a%2Fb" -- and Hadoop's Path, which Iceberg's own file://
     * FileIO goes through, and PyIceberg both create that directory under
     * that very name.  So "%2F" is three characters of a name, and "%2E%2E"
     * a name, not "..".
     */
    static File file(String path) {
        if (path == null || path.isEmpty()) {
            throw AgentException.invalidArgument("local file path is empty");
        }
        if (path.regionMatches(true, 0, "file:", 0, 5)) {
            String rest = path.substring(5);
            if (rest.startsWith("//")) {
                String afterSlashes = rest.substring(2);
                if (!afterSlashes.startsWith("/")) {
                    throw AgentException.invalidArgument("local file URI must not have a host: "
                            + Locations.redact(path));
                }
                return new File(afterSlashes);
            }
            if (rest.startsWith("/")) {
                return new File(rest);
            }
            throw AgentException.invalidArgument("local file URI must have an absolute path: "
                    + Locations.redact(path));
        }
        return new File(path);
    }
}
