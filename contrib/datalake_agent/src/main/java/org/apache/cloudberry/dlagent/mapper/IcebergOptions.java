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

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * A request's options in Iceberg's terms.
 *
 * @param catalogName       the catalog_name option, or "" when none was given
 * @param catalogProperties what CatalogUtil.buildIcebergCatalog takes: Iceberg's
 *                          own keys ("type", "uri", "warehouse", "credential",
 *                          "header.*"), and "cloudberry.*" keys for what Iceberg
 *                          has no property for, such as the Kerberos login
 * @param fileIoProperties  what FileIO.initialize takes, for the storage the
 *                          table's location names: "s3.*" and "client.region"
 *                          for S3, none for a local volume (StorageScheme)
 * @param location          the volume's base_path, or ""
 * @param metadataLocation  the metadata_location option: the exact version of
 *                          the table a request is about, or "" when the
 *                          request names the table only through a catalog
 * @param tableLocation     the table_location option: where CreateTable puts
 *                          a table that no catalog places, or ""
 * @param secrets           every credential value among the options, for the
 *                          caller to scrub from what it logs
 */
public record IcebergOptions(String catalogName, Map<String, String> catalogProperties,
                             Map<String, String> fileIoProperties, String location,
                             String metadataLocation, String tableLocation,
                             Set<String> secrets) {
    public IcebergOptions {
        metadataLocation = metadataLocation == null ? "" : metadataLocation;
        tableLocation = tableLocation == null ? "" : tableLocation;
        catalogProperties = Collections.unmodifiableMap(new LinkedHashMap<>(catalogProperties));
        fileIoProperties = Collections.unmodifiableMap(new LinkedHashMap<>(fileIoProperties));
        secrets = Collections.unmodifiableSet(new LinkedHashSet<>(secrets));
    }

    /** Leaves the property values out: they include credentials. */
    @Override
    public String toString() {
        return "IcebergOptions[catalogName=" + catalogName
                + ", catalogProperties=" + catalogProperties.keySet()
                + ", fileIoProperties=" + fileIoProperties.keySet()
                + ", location=" + location
                + ", metadataLocation=" + metadataLocation
                + ", tableLocation=" + tableLocation + "]";
    }
}
