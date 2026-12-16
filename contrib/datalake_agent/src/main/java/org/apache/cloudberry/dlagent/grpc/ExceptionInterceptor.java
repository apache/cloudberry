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

import io.grpc.ForwardingServerCall;
import io.grpc.ForwardingServerCallListener;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Closes a call whose service threw, with the status and ErrorDetail
 * {@link GrpcErrors#fromThrowable} makes of the exception.  Left to itself
 * gRPC would close it UNKNOWN with nothing to go on, and log the exception
 * unscrubbed.
 *
 * A service may also end its call with a failure itself, through
 * observer.onError, rather than throw; Unimplemented does.
 * RequestContextInterceptor gives such a failure its ErrorDetail, and this
 * logs it as fromThrowable logs a thrown one.  Both are logged here, around
 * the service, so that a call refused before it reached one -- a missing
 * bearer token, the readiness gate -- is not.
 */
public final class ExceptionInterceptor implements ServerInterceptor {
    private static final Logger LOG = LoggerFactory.getLogger(ExceptionInterceptor.class);

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
            ServerCall<ReqT, RespT> call, Metadata headers,
            ServerCallHandler<ReqT, RespT> next) {
        final ServerCall.Listener<ReqT> delegate;
        try {
            delegate = next.startCall(logFailedClose(call), headers);
        } catch (RuntimeException | Error error) {
            close(call, error);
            return new ServerCall.Listener<>() { };
        }
        return new ForwardingServerCallListener.SimpleForwardingServerCallListener<>(delegate) {
            @Override
            public void onMessage(ReqT message) {
                try {
                    super.onMessage(message);
                } catch (RuntimeException | Error error) {
                    close(call, error);
                }
            }

            @Override
            public void onHalfClose() {
                try {
                    super.onHalfClose();
                } catch (RuntimeException | Error error) {
                    close(call, error);
                }
            }

            @Override
            public void onReady() {
                try {
                    super.onReady();
                } catch (RuntimeException | Error error) {
                    close(call, error);
                }
            }
        };
    }

    /*
     * The call as the service sees it.  A failure the service closes it with
     * that has no ErrorDetail yet is logged with the one
     * RequestContextInterceptor will give it: type "Status", the description
     * as its message.  If it has a cause and no description it is
     * unexpected, and RequestContextInterceptor logs it at ERROR instead.
     */
    private static <ReqT, RespT> ServerCall<ReqT, RespT> logFailedClose(ServerCall<ReqT, RespT> call) {
        RequestContext request = RequestContext.current();
        if (request == null) {
            // Nothing outside gives such a failure a correlation id.
            return call;
        }
        return new ForwardingServerCall.SimpleForwardingServerCall<>(call) {
            @Override
            public void close(Status status, Metadata trailers) {
                String description = status.getDescription();
                boolean described = description != null && !description.isBlank();
                if (!status.isOk() && !trailers.containsKey(GrpcErrors.STATUS_DETAILS_KEY)
                        && (described || status.getCause() == null)) {
                    GrpcErrors.logFailure(LOG, request.correlationId(),
                            getMethodDescriptor().getFullMethodName(),
                            status.getCode(), GrpcErrors.businessCodeFor(status.getCode()), "Status",
                            description, status.getCause());
                }
                super.close(status, trailers);
            }
        };
    }

    private static <ReqT, RespT> void close(ServerCall<ReqT, RespT> call, Throwable error) {
        RequestContext request = RequestContext.current();
        String correlationId = request != null ? request.correlationId() : GrpcErrors.newCorrelationId();
        StatusRuntimeException mapped = GrpcErrors.fromThrowable(error, correlationId,
                call.getMethodDescriptor().getFullMethodName(), LOG);
        try {
            call.close(mapped.getStatus(), mapped.getTrailers());
        } catch (IllegalStateException alreadyClosed) {
            // The service closed the call before it threw; the client already has its answer.
            LOG.debug("call already closed; correlation_id={}", correlationId);
        }
    }
}
