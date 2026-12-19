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

import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.apache.cloudberry.dlagent.proto.BusinessErrorCode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Optional;

/**
 * Refuses a client the agent cannot serve, before its call reaches a service.
 *
 * A client older than the minimum may send a request whose new fields it
 * never set, and several of them read as "none" at their zero value; serving
 * it could, say, commit against no snapshot rather than the one it planned
 * against.  So the call is refused with FAILED_PRECONDITION, naming both
 * versions.  The contract has no business code for this; the client tells it
 * apart by the ErrorDetail type, "VersionMismatch", and its labels.
 *
 * Health is not wrapped by this: it is how a client of any version finds out
 * whether, and which, agent is there.
 */
public final class ClientVersionInterceptor implements ServerInterceptor {
    private static final Logger LOG = LoggerFactory.getLogger(ClientVersionInterceptor.class);
    public static final String ERROR_TYPE = "VersionMismatch";

    private final VersionInfo versionInfo;

    public ClientVersionInterceptor(VersionInfo versionInfo) {
        this.versionInfo = versionInfo;
    }

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
            ServerCall<ReqT, RespT> call, Metadata headers,
            ServerCallHandler<ReqT, RespT> next) {
        String clientVersion = headers.get(RequestContextInterceptor.CLIENT_VERSION_KEY);
        Optional<String> refusal = versionInfo.refusal(clientVersion);
        if (refusal.isEmpty()) {
            return next.startCall(call, headers);
        }
        RequestContext request = RequestContext.current();
        String correlationId = request != null ? request.correlationId() : GrpcErrors.newCorrelationId();
        LOG.warn("refused {}: {} (correlation_id={}, code={}, type={})",
                call.getMethodDescriptor().getFullMethodName(), refusal.get(), correlationId,
                Status.Code.FAILED_PRECONDITION, ERROR_TYPE);
        StatusRuntimeException refused = GrpcErrors.status(Status.Code.FAILED_PRECONDITION,
                BusinessErrorCode.BUSINESS_ERROR_UNSPECIFIED, ERROR_TYPE, refusal.get(), correlationId,
                Map.of("client_version", clientVersion == null ? "" : clientVersion.trim(),
                        "server_version", versionInfo.serverVersion(),
                        "min_client_version", versionInfo.minClientVersion()));
        call.close(refused.getStatus(), refused.getTrailers());
        return new ServerCall.Listener<>() { };
    }
}
