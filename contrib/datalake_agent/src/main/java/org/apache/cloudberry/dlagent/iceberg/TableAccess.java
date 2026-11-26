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

import java.util.Map;

/**
 * How one request reaches one table without a catalog.
 *
 * Every location a request carries comes through here, and an S3 one with a
 * '?' or a '#' in it is refused as the request arrives, INVALID_ARGUMENT
 * (Locations.requireNoQueryOrFragment).
 *
 * @param name             the table's name, for Iceberg's Table.name() and
 *                         messages; it locates nothing
 * @param metadataLocation the exact metadata file the request is about, or ""
 *                         for a CreateTable that lets the agent name it
 * @param tableLocation    where a new table's data and metadata go, if provided
 *                         on the request (used by CreateTable), or ""
 * @param fileIoProperties what the FileIO is built with, credentials included
 */
public record TableAccess(String name, String metadataLocation, String tableLocation,
                          Map<String, String> fileIoProperties) {
    public TableAccess {
        metadataLocation = metadataLocation == null ? "" : metadataLocation;
        tableLocation = tableLocation == null ? "" : tableLocation;
        Locations.requireNoQueryOrFragment(metadataLocation);
        Locations.requireNoQueryOrFragment(tableLocation);
        fileIoProperties = Map.copyOf(fileIoProperties);
    }

    /** Leaves the properties out: they include credentials. */
    @Override
    public String toString() {
        return "TableAccess[name=" + name + ", metadataLocation=" + metadataLocation
                + ", tableLocation=" + tableLocation + "]";
    }
}
