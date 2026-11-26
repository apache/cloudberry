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
package org.apache.cloudberry.dlagent.grpc;

import io.grpc.Context;

/**
 * What the agent knows about the call in progress, apart from its message.
 *
 * @param correlationId  ties the client's ErrorDetail to the server's log lines
 * @param fullMethodName "cloudberry.datalake.v1.IcebergCatalogService/LoadTable"
 * @param clientVersion  the x-cloudberry-client-version the client sent, or ""
 */
public record RequestContext(String correlationId, String fullMethodName, String clientVersion) {
    static final Context.Key<RequestContext> KEY = Context.key("dlagent-request-context");

    /** The current call's context, or null outside a call. */
    public static RequestContext current() {
        return KEY.get();
    }
}
