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
package org.apache.cloudberry.dlagent.mapper;

import org.apache.cloudberry.dlagent.error.AgentException;

import java.util.Locale;

/**
 * The kind of storage a table lives on, from the scheme of its location, and
 * the {@link StorageOptionMapper} that writes its FileIO properties.
 *
 * The schemes are the ones datalake_fdw's storage layer serves (the
 * DatalakeLocation whitelist) and iceberg/ResolvingFileIO reaches: s3:// with
 * the s3a:// and s3n:// spellings Hadoop-era tables carry, and file://.  OSS
 * and COS reached through their S3-compatible endpoints are s3:// too.
 *
 * Another kind of storage gets a constant and a mapper of its own, which
 * writes its own FileIO's properties and never S3's: gs:// the "gcs.*" of
 * GCSFileIO, abfs:// and abfss:// the "adls.*" of ADLSFileIO, a native oss://
 * the "oss.*" of OSSFileIO, hdfs:// the Hadoop configuration HadoopFileIO
 * reads.  Until then such a location is refused here, by its scheme.
 */
enum StorageScheme {
    S3(new S3StorageOptionMapper()),
    LOCAL(new LocalStorageOptionMapper());

    private final StorageOptionMapper mapper;

    StorageScheme(StorageOptionMapper mapper) {
        this.mapper = mapper;
    }

    StorageOptionMapper mapper() {
        return mapper;
    }

    /**
     * The storage a location is on.  No location is S3: a request that names
     * its table some other way -- by a field of its own message, or through a
     * catalog -- was always given S3's properties, and still is.  An absolute
     * path without a scheme is a local one, as datalake_fdw takes it.
     *
     * The messages name only the scheme: a location may carry a secret in
     * its userinfo or query string.
     */
    static StorageScheme of(String location) {
        if (location == null || location.isEmpty()) {
            return S3;
        }
        if (location.startsWith("/")) {
            return LOCAL;
        }
        int colon = location.indexOf(':');
        if (colon <= 0) {
            throw AgentException.invalidArgument("a table location must be a URI, such as"
                    + " s3://bucket/path or file:///path, or an absolute local path");
        }
        String scheme = location.substring(0, colon).toLowerCase(Locale.ROOT);
        return switch (scheme) {
            case "s3", "s3a", "s3n" -> S3;
            case "file" -> LOCAL;
            default -> throw AgentException.invalidArgument("the agent cannot reach \"" + scheme
                    + "://\" locations; it serves s3:// and file://");
        };
    }
}
