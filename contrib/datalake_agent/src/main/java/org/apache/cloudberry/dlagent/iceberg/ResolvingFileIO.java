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
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.SupportsPrefixOperations;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Map;

/**
 * The FileIO every table is read and written through: S3FileIO for s3://
 * (and the s3a:// and s3n:// spellings Hadoop-era tables carry), LocalFileIO
 * for file://.  Anything else is refused by name.
 *
 * Iceberg has a ResolvingFileIO of its own, but its fallback for every
 * scheme it does not know is HadoopFileIO, so it would bring Hadoop in for
 * file:// alone.  The two schemes here are the ones datalake_fdw's storage
 * layer serves; HDFS joins when the agent gets a Hadoop dependency for the
 * Hive catalog anyway.
 *
 * The properties are the request's, from RequestOptionMapper, credentials
 * included.  One instance is shared by every request that sends the same
 * properties (FileIOCache), so its delegates are created once, on first use.
 */
final class ResolvingFileIO implements SupportsPrefixOperations {
    private static final long serialVersionUID = 1L;

    private final Map<String, String> properties;
    private volatile S3FileIO s3;
    private volatile LocalFileIO local;
    private volatile boolean closed;

    ResolvingFileIO(Map<String, String> properties) {
        this.properties = Map.copyOf(properties);
    }

    @Override
    public InputFile newInputFile(String path) {
        return delegate(path).newInputFile(path);
    }

    @Override
    public InputFile newInputFile(String path, long length) {
        return delegate(path).newInputFile(path, length);
    }

    @Override
    public OutputFile newOutputFile(String path) {
        SupportsPrefixOperations target = delegate(path);
        OutputFile file = target.newOutputFile(path);
        if (target instanceof S3FileIO s3Io) {
            return exclusiveS3Output(s3Io, path, file);
        }
        return file;
    }

    /*
     * Iceberg's S3OutputFile.create() does HEAD-then-PUT, which allows two
     * concurrent writers to overwrite each other.  Use S3 conditional PUT
     * (If-None-Match: *) for create() so exclusive metadata writes are atomic.
     */
    private static OutputFile exclusiveS3Output(S3FileIO s3Io, String path, OutputFile delegate) {
        S3Location loc = parseS3Uri(path, true);
        return new OutputFile() {
            @Override
            public PositionOutputStream create() {
                return new ExclusiveS3OutputStream(s3Io, path, loc);
            }

            @Override
            public PositionOutputStream createOrOverwrite() {
                return delegate.createOrOverwrite();
            }

            @Override
            public String location() {
                return delegate.location();
            }

            @Override
            public InputFile toInputFile() {
                return delegate.toInputFile();
            }
        };
    }

    private record S3Location(String bucket, String key) { }

    static S3Location parseS3Uri(String path, boolean requireKey) {
        int sep = path.indexOf("://");
        if (sep < 0) {
            throw AgentException.invalidArgument("invalid S3 URI (missing \"://\"): " + path);
        }
        String rest = path.substring(sep + 3);
        int slash = rest.indexOf('/');
        if (slash <= 0 || (requireKey && slash == rest.length() - 1)) {
            throw AgentException.invalidArgument("invalid S3 URI (expected s3://bucket/key): " + path);
        }
        return new S3Location(rest.substring(0, slash), rest.substring(slash + 1));
    }

    private static final class ExclusiveS3OutputStream extends PositionOutputStream {
        private static final int SPILL_BYTES = 4 * 1024 * 1024;

        private final S3FileIO s3Io;
        private final String path;
        private final S3Location loc;
        private ByteArrayOutputStream memory = new ByteArrayOutputStream(8192);
        private Path spillFile;
        private OutputStream spillOut;
        private long pos;
        private boolean failed;
        private boolean closed;

        private ExclusiveS3OutputStream(S3FileIO s3Io, String path, S3Location loc) {
            this.s3Io = s3Io;
            this.path = path;
            this.loc = loc;
        }

        @Override
        public long getPos() {
            return pos;
        }

        @Override
        public void write(int b) throws IOException {
            try {
                maybeSpill(1);
                if (spillOut != null) {
                    spillOut.write(b);
                } else {
                    memory.write(b);
                }
                pos++;
            } catch (IOException e) {
                failed = true;
                throw e;
            }
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            try {
                maybeSpill(len);
                if (spillOut != null) {
                    spillOut.write(b, off, len);
                } else {
                    memory.write(b, off, len);
                }
                pos += len;
            } catch (IOException e) {
                failed = true;
                throw e;
            }
        }

        private void maybeSpill(int incoming) throws IOException {
            if (spillOut == null && pos + incoming > SPILL_BYTES) {
                spillFile = Files.createTempFile("dlagent-s3-", ".tmp");
                spillOut = Files.newOutputStream(spillFile);
                memory.writeTo(spillOut);
                memory = null;
            }
        }

        @Override
        public void flush() throws IOException {
            if (spillOut != null) {
                spillOut.flush();
            }
        }

        @Override
        public void close() throws IOException {
            if (closed) {
                return;
            }
            closed = true;
            try {
                if (spillOut != null) {
                    spillOut.close();
                }
                if (failed) {
                    return;
                }
                PutObjectRequest request = PutObjectRequest.builder()
                        .bucket(loc.bucket())
                        .key(loc.key())
                        .ifNoneMatch("*")
                        .build();
                RequestBody body = spillFile != null
                        ? RequestBody.fromFile(spillFile)
                        : RequestBody.fromBytes(memory.toByteArray());
                try {
                    s3Io.client(path).putObject(request, body);
                } catch (S3Exception s3Error) {
                    int code = s3Error.statusCode();
                    if (code == 412 || code == 409) {
                        throw new AlreadyExistsException(s3Error, "file already exists: %s", path);
                    }
                    throw s3Error;
                }
            } finally {
                if (spillFile != null) {
                    try {
                        Files.deleteIfExists(spillFile);
                    } catch (IOException ignored) {
                        // Best-effort cleanup of temp spill file.
                    }
                }
            }
        }
    }

    @Override
    public void deleteFile(String path) {
        delegate(path).deleteFile(path);
    }

    @Override
    public Iterable<FileInfo> listPrefix(String prefix) {
        return delegate(prefix).listPrefix(prefix);
    }

    @Override
    public void deletePrefix(String prefix) {
        delegate(prefix).deletePrefix(prefix);
    }

    /** What the request configured, credentials included; never logged. */
    @Override
    public Map<String, String> properties() {
        return properties;
    }

    @Override
    public void initialize(Map<String, String> ignored) {
        // Built from the request's properties; nothing reconfigures it afterwards.
    }

    @Override
    public synchronized void close() {
        closed = true;
        if (s3 != null) {
            s3.close();
            s3 = null;
        }
        local = null;
    }

    boolean isClosed() {
        return closed;
    }

    private SupportsPrefixOperations delegate(String path) {
        String scheme = scheme(path);
        switch (scheme) {
            case "s3", "s3a", "s3n" -> {
                parseS3Uri(path, false);
                return s3();
            }
            case "file" -> {
                return local();
            }
            default -> throw AgentException.invalidArgument("the agent cannot reach \"" + scheme
                    + "://\" locations; it serves s3:// and file://");
        }
    }

    private S3FileIO s3() {
        S3FileIO io = s3;
        if (io == null) {
            synchronized (this) {
                if (s3 == null) {
                    S3FileIO created = new S3FileIO();
                    created.initialize(properties);
                    s3 = created;
                }
                io = s3;
            }
        }
        return io;
    }

    private LocalFileIO local() {
        LocalFileIO io = local;
        if (io == null) {
            synchronized (this) {
                if (local == null) {
                    local = new LocalFileIO();
                }
                io = local;
            }
        }
        return io;
    }

    /* A location without a scheme is a local path, as datalake_fdw takes it. */
    static String scheme(String path) {
        if (path == null || path.isEmpty()) {
            throw AgentException.invalidArgument("a storage location is empty");
        }
        if (path.startsWith("/")) {
            return "file";
        }
        int colon = path.indexOf(':');
        if (colon <= 0) {
            throw AgentException.invalidArgument("\"" + path + "\" is not a storage location;"
                    + " expected s3://bucket/path or file:///path");
        }
        return path.substring(0, colon).toLowerCase(Locale.ROOT);
    }
}
