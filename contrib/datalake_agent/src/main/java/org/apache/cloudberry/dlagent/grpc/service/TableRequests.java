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
package org.apache.cloudberry.dlagent.grpc.service;

import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.apache.cloudberry.dlagent.error.AgentException;
import org.apache.cloudberry.dlagent.iceberg.TableAccess;
import org.apache.cloudberry.dlagent.mapper.IcebergOptions;
import org.apache.cloudberry.dlagent.mapper.RequestOptionMapper;
import org.apache.cloudberry.dlagent.proto.Header;
import org.apache.cloudberry.dlagent.proto.StorageConfig;
import org.apache.cloudberry.dlagent.proto.TableIdentifier;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * From a request to the table it reaches.
 *
 * datalake_fdw sends the options of the table's foreign server and user
 * mapping as request headers or StorageConfig.options, under the fdw's own
 * names, except the credentials, which go in StorageConfig.credentials.
 * RequestOptionMapper turns them into Iceberg's terms.  Among them,
 * metadata_location names the exact version of the table, which is what this
 * agent serves.
 *
 * A request without one names its table only by name, and finding the
 * current version of a table by name is a catalog's job.  This agent has no
 * catalog: the Builtin catalog keeps its pointers on the coordinator and
 * sends the version it means, and the external catalogs reach the agent
 * through providers that are not part of it yet.  Such a request is answered
 * UNIMPLEMENTED, naming the RPC, as every RPC was before the agent had any:
 * the client sees an operation this agent cannot do rather than a request it
 * got wrong.
 */
final class TableRequests {
    private final RequestOptionMapper mapper;

    TableRequests(RequestOptionMapper mapper) {
        this.mapper = mapper;
    }

    /**
     * The table a request reaches by its metadata location.
     *
     * @param explicitLocation a metadata_location the request carries in a
     *                         field of its own (GetFragmentRequest), or ""
     * @param creating         a CreateTable, which may give the table's
     *                         location instead, for the agent to name the
     *                         first file
     * @param tableLocation    that location, CreateTableRequest.location, or ""
     */
    TableAccess access(MethodDescriptor<?, ?> method, TableIdentifier table, List<Header> headers,
                       StorageConfig storage, String explicitLocation, boolean creating,
                       String tableLocation) {
        Map<String, String> options = options(headers);
        RequestOptionMapper.options(storage).forEach((key, value) -> {
            String previous = options.putIfAbsent(key, value);
            if (previous != null && !previous.equals(value)) {
                throw AgentException.invalidArgument("option \"" + key
                        + "\" is given twice, with different values");
            }
        });
        IcebergOptions mapped = mapper.map(options);
        String location = mapped.metadataLocation();
        if (!explicitLocation.isEmpty()) {
            if (!location.isEmpty() && !location.equals(explicitLocation)) {
                throw AgentException.invalidArgument("the request names two metadata locations");
            }
            location = explicitLocation;
        }
        String newTableLocation = mapped.tableLocation();
        if (!tableLocation.isEmpty()) {
            if (!newTableLocation.isEmpty() && !newTableLocation.equals(tableLocation)) {
                throw AgentException.invalidArgument("the request names two table locations");
            }
            newTableLocation = tableLocation;
        }
        if (location.isEmpty() && !(creating && !newTableLocation.isEmpty())) {
            throw needsCatalog(method, mapped);
        }
        return new TableAccess(name(table, location), location, newTableLocation,
                mapped.fileIoProperties());
    }

    /** UNIMPLEMENTED for an RPC that only a catalog can serve, whatever it is given. */
    static io.grpc.StatusRuntimeException needsCommitCatalog(MethodDescriptor<?, ?> method) {
        return Status.UNIMPLEMENTED.withDescription(method.getFullMethodName()
                + " is not implemented by this datalake agent: committing needs a catalog."
                + " Stage the change with Append or Update and swap the table's pointer to the"
                + " staged metadata file, or reach the table through a catalog provider")
                .asRuntimeException();
    }

    private static io.grpc.StatusRuntimeException needsCatalog(MethodDescriptor<?, ?> method,
                                                               IcebergOptions options) {
        String type = options.catalogProperties().getOrDefault("type", "");
        String why = type.isEmpty()
                ? "the request names its table only by name, and finding a table by name needs a"
                        + " catalog; this agent serves tables by metadata_location"
                : "\"" + type + "\" catalogs are not served by this agent yet; it serves tables by"
                        + " metadata_location";
        return Status.UNIMPLEMENTED.withDescription(method.getFullMethodName()
                + " is not implemented by this datalake agent for this request: " + why)
                .asRuntimeException();
    }

    /* One value per option, as datalake_fdw sends them, and never a credential. */
    private static Map<String, String> options(List<Header> headers) {
        Map<String, String> result = new LinkedHashMap<>();
        for (Header header : headers) {
            if (RequestOptionMapper.isDeclaredCredentialOption(header.getKey())) {
                throw AgentException.invalidArgument("option \"" + header.getKey()
                        + "\" is a credential, and goes in StorageConfig.credentials, not in a header");
            }
            if (header.getValuesCount() != 1) {
                throw AgentException.invalidArgument("option \"" + header.getKey()
                        + "\" must have exactly one value");
            }
            if (result.put(header.getKey(), header.getValues(0)) != null) {
                throw AgentException.invalidArgument("option \"" + header.getKey()
                        + "\" is given twice");
            }
        }
        return result;
    }

    /* The name Iceberg reports the table under; it locates nothing. */
    private static String name(TableIdentifier table, String location) {
        List<String> parts = new ArrayList<>();
        if (!table.getPrefix().isEmpty()) {
            parts.add(table.getPrefix());
        }
        parts.addAll(table.getNamespaceList());
        if (!table.getName().isEmpty()) {
            parts.add(table.getName());
        }
        return parts.isEmpty() ? location : String.join(".", parts);
    }
}
