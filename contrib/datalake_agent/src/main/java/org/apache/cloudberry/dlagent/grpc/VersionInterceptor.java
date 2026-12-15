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

import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import io.grpc.ForwardingServerCall;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import org.apache.cloudberry.dlagent.proto.ResponseHeader;

/**
 * Tells the client which contract this agent speaks, on every call.
 *
 * The two versions go into the response metadata -- the headers, or the
 * trailers of a call that fails before sending any -- and into the
 * response_header field of every response message that has one.  This runs
 * outermost and on every service, health included: a client whose first call
 * is a health check learns the versions from it, and can refuse an
 * incompatible agent before sending anything that changes a table.
 */
public final class VersionInterceptor implements ServerInterceptor {
    public static final Metadata.Key<String> SERVER_VERSION_KEY =
            Metadata.Key.of("x-cloudberry-server-version", Metadata.ASCII_STRING_MARSHALLER);
    public static final Metadata.Key<String> MIN_CLIENT_VERSION_KEY =
            Metadata.Key.of("x-cloudberry-min-client-version", Metadata.ASCII_STRING_MARSHALLER);

    private final VersionInfo versionInfo;

    public VersionInterceptor(VersionInfo versionInfo) {
        this.versionInfo = versionInfo;
    }

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
            ServerCall<ReqT, RespT> call, Metadata headers,
            ServerCallHandler<ReqT, RespT> next) {
        ServerCall<ReqT, RespT> versioned = new ForwardingServerCall.SimpleForwardingServerCall<>(call) {
            private boolean headersSent;

            @Override
            public void sendHeaders(Metadata responseHeaders) {
                addVersions(responseHeaders);
                headersSent = true;
                super.sendHeaders(responseHeaders);
            }

            @Override
            @SuppressWarnings("unchecked")
            public void sendMessage(RespT message) {
                super.sendMessage((RespT) withResponseHeader(message));
            }

            @Override
            public void close(Status status, Metadata trailers) {
                if (!headersSent) {
                    addVersions(trailers);
                }
                super.close(status, trailers);
            }
        };
        return next.startCall(versioned, headers);
    }

    private Object withResponseHeader(Object response) {
        if (!(response instanceof Message message)) {
            return response;
        }
        Descriptors.FieldDescriptor field =
                message.getDescriptorForType().findFieldByName("response_header");
        if (field == null || field.getJavaType() != Descriptors.FieldDescriptor.JavaType.MESSAGE
                || !field.getMessageType().getFullName().equals(ResponseHeader.getDescriptor().getFullName())) {
            return response;
        }
        return message.toBuilder().setField(field, versionInfo.responseHeader()).build();
    }

    private void addVersions(Metadata metadata) {
        metadata.discardAll(SERVER_VERSION_KEY);
        metadata.discardAll(MIN_CLIENT_VERSION_KEY);
        metadata.put(SERVER_VERSION_KEY, versionInfo.serverVersion());
        metadata.put(MIN_CLIENT_VERSION_KEY, versionInfo.minClientVersion());
    }
}
