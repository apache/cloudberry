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
package org.apache.cloudberry.dlagent.security;

import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import org.apache.cloudberry.dlagent.grpc.RequestContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;

/**
 * Admits a TCP call only with "authorization: Bearer <token>" naming a token
 * from the token file.  A Unix socket needs none of this: its file mode
 * already says who may connect.
 */
public final class BearerTokenInterceptor implements ServerInterceptor {
    private static final Logger LOG = LoggerFactory.getLogger(BearerTokenInterceptor.class);
    public static final Metadata.Key<String> AUTHORIZATION =
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
    private static final String PREFIX = "Bearer ";

    private final TokenFileProvider provider;

    public BearerTokenInterceptor(TokenFileProvider provider) {
        this.provider = provider;
    }

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
            ServerCall<ReqT, RespT> call, Metadata headers,
            ServerCallHandler<ReqT, RespT> next) {
        String authorization = headers.get(AUTHORIZATION);
        if (authorization == null || !authorization.startsWith(PREFIX)) {
            return refuse(call, Status.UNAUTHENTICATED.withDescription("missing bearer token"));
        }
        byte[] presented = authorization.substring(PREFIX.length()).trim()
                .getBytes(StandardCharsets.UTF_8);
        final boolean accepted;
        try {
            accepted = provider.matches(presented);
        } catch (IllegalStateException unreadable) {
            /*
             * The file went bad after startup: removed, or its mode loosened.
             * That is the server's fault, not the client's, and accepting the
             * last tokens read would keep honouring a file its owner may have
             * just revoked.  The line names the correlation id the client is
             * given, the call's own from RequestContextInterceptor outside this
             * one, so the id a client reports finds it, as it finds every other
             * failure the agent logs.
             */
            RequestContext request = RequestContext.current();
            LOG.error("refusing calls: {} (correlation_id={}, method={})", unreadable.getMessage(),
                    request != null ? request.correlationId() : "unknown",
                    call.getMethodDescriptor().getFullMethodName());
            return refuse(call, Status.UNAVAILABLE.withDescription(
                    "the agent cannot read its bearer token file"));
        }
        if (!accepted) {
            return refuse(call, Status.UNAUTHENTICATED.withDescription("invalid bearer token"));
        }
        return next.startCall(call, headers);
    }

    private static <ReqT, RespT> ServerCall.Listener<ReqT> refuse(ServerCall<ReqT, RespT> call,
                                                                Status status) {
        call.close(status, new Metadata());
        return new ServerCall.Listener<>() { };
    }
}
