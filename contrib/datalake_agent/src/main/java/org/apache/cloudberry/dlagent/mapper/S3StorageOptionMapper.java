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
import org.apache.cloudberry.dlagent.mapper.OptionKeys.Fdw;
import org.apache.cloudberry.dlagent.mapper.OptionKeys.S3;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * S3 and everything that speaks its protocol: AWS S3, MinIO, SeaweedFS,
 * Ceph RGW, and OSS or COS through their S3-compatible endpoints.
 *
 * The S3 client in datalake_fdw (s3_file_system.cpp) decides three things
 * when the options leave them out, and the agent reaching the same bucket has
 * to decide them the same way, or a table the segments can read is one the
 * agent cannot:
 *
 *  - no region is us-east-1; the Java SDK would otherwise look for one in the
 *    environment and fail where there is none;
 *  - no path_style_access with an endpoint given is path style, because an
 *    endpoint you run yourself rarely has a DNS name per bucket;
 *  - half a key pair is refused rather than completed from the host's own
 *    credentials, which would run the request as somebody else.
 */
final class S3StorageOptionMapper implements StorageOptionMapper {
    static final String DEFAULT_REGION = "us-east-1";

    @Override
    public Map<String, String> map(Map<String, String> options) {
        Map<String, String> fileIo = new LinkedHashMap<>();
        options.forEach((name, value) -> {
            switch (name) {
                case Fdw.ENDPOINT -> fileIo.put(S3.ENDPOINT, endpoint(value));
                case Fdw.REGION -> fileIo.put(S3.CLIENT_REGION, value);
                case Fdw.PATH_STYLE_ACCESS -> fileIo.put(S3.PATH_STYLE_ACCESS, bool(name, value));
                case Fdw.ACCESS_KEY_ID -> fileIo.put(S3.ACCESS_KEY_ID, value);
                case Fdw.SECRET_ACCESS_KEY -> fileIo.put(S3.SECRET_ACCESS_KEY, value);
                case Fdw.SESSION_TOKEN -> fileIo.put(S3.SESSION_TOKEN, value);
                default -> throw AgentException.invalidArgument(
                        "option \"" + name + "\" is not an S3 storage option");
            }
        });

        fileIo.putIfAbsent(S3.CLIENT_REGION, DEFAULT_REGION);
        if (!options.containsKey(Fdw.PATH_STYLE_ACCESS)
                && !fileIo.getOrDefault(S3.ENDPOINT, "").isEmpty()) {
            fileIo.put(S3.PATH_STYLE_ACCESS, "true");
        }
        boolean hasKey = !fileIo.getOrDefault(S3.ACCESS_KEY_ID, "").isEmpty();
        boolean hasSecret = !fileIo.getOrDefault(S3.SECRET_ACCESS_KEY, "").isEmpty();
        if (hasKey != hasSecret) {
            throw AgentException.invalidArgument(hasKey
                    ? "the user mapping has " + Fdw.ACCESS_KEY_ID + " but no " + Fdw.SECRET_ACCESS_KEY
                    : "the user mapping has " + Fdw.SECRET_ACCESS_KEY + " but no " + Fdw.ACCESS_KEY_ID);
        }
        return fileIo;
    }

    /*
     * datalake_fdw takes "host:port" as well as a URL, and talks HTTPS to the
     * former; S3FileIO needs a URL.
     */
    private static String endpoint(String value) {
        if (value.isEmpty() || value.contains("://")) {
            return value;
        }
        return "https://" + value;
    }

    /* PostgreSQL's spellings of a boolean, as the fdw accepted it. */
    private static String bool(String name, String value) {
        return switch (value.toLowerCase(Locale.ROOT)) {
            case "true", "on", "yes", "1", "t", "y" -> "true";
            case "false", "off", "no", "0", "f", "n" -> "false";
            default -> throw AgentException.invalidArgument(
                    "option \"" + name + "\" must be a boolean");
        };
    }
}
