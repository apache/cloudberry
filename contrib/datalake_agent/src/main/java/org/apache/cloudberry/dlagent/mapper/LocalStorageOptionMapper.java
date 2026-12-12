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

import java.util.Map;

/**
 * file:// storage, which needs no FileIO property: S3's defaults -- a
 * region, path-style addressing -- mean nothing to a local file, so a local
 * volume that names no S3 option gets none.
 *
 * A request may still carry S3 options with a local location -- a test, or a
 * table some of whose files are on S3.  One FileIO serves every path a table
 * names (iceberg/ResolvingFileIO), so those options are mapped exactly as for
 * S3, defaults and checks included, as they always were.
 */
final class LocalStorageOptionMapper implements StorageOptionMapper {
    private final S3StorageOptionMapper s3 = new S3StorageOptionMapper();

    @Override
    public Map<String, String> map(Map<String, String> options) {
        return options.isEmpty() ? Map.of() : s3.map(options);
    }
}
