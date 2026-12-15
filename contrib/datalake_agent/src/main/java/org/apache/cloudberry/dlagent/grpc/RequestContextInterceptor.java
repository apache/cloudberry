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

import com.google.protobuf.Message;
import com.google.protobuf.TextFormat;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.ForwardingServerCall;
import io.grpc.ForwardingServerCallListener;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.apache.cloudberry.dlagent.error.RequestCancellation;
import org.apache.cloudberry.dlagent.security.CredentialScrubber;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

/**
 * Gives every call a {@link RequestContext}, a scrub scope and an ErrorDetail.
 *
 * It sits outside everything that can refuse a call -- authentication, the
 * version check, the service -- so that:
 * <ul>
 * <li>each failure, whoever raised it, ends with one ErrorDetail carrying the
 *     call's correlation id, and with its message scrubbed;</li>
 * <li>each listener callback runs in a scrub scope holding the credential
 *     values the request carried, so no log line written during the call can
 *     print them;</li>
 * <li>each listener callback runs with the call's cancellation bound as the
 *     thread's {@link RequestCancellation}, so request code that blocks
 *     (OperationClaims) stops when the client cancels or the deadline passes,
 *     without knowing about gRPC;</li>
 * <li>at DEBUG, the call is logged as it starts, with each request message,
 *     and as it ends.</li>
 * </ul>
 */
public final class RequestContextInterceptor implements ServerInterceptor {
    private static final Logger LOG = LoggerFactory.getLogger(RequestContextInterceptor.class);

    public static final Metadata.Key<String> CLIENT_VERSION_KEY =
            Metadata.Key.of("x-cloudberry-client-version", Metadata.ASCII_STRING_MARSHALLER);
    /** A client may name the correlation id; it then finds its own id in the agent's log. */
    public static final Metadata.Key<String> CORRELATION_ID_KEY =
            Metadata.Key.of("x-cloudberry-correlation-id", Metadata.ASCII_STRING_MARSHALLER);
    private static final Pattern SAFE_CORRELATION_ID = Pattern.compile("[A-Za-z0-9._:-]{1,64}");

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
            ServerCall<ReqT, RespT> call, Metadata headers,
            ServerCallHandler<ReqT, RespT> next) {
        String offered = headers.get(CORRELATION_ID_KEY);
        String correlationId = offered != null && SAFE_CORRELATION_ID.matcher(offered).matches()
                ? offered : GrpcErrors.newCorrelationId();
        String clientVersion = headers.get(CLIENT_VERSION_KEY);
        RequestContext request = new RequestContext(correlationId,
                call.getMethodDescriptor().getFullMethodName(),
                clientVersion == null ? "" : clientVersion);
        Set<String> secrets = ConcurrentHashMap.newKeySet();

        LOG.debug("call started: {} correlation_id={} client_version={}",
                request.fullMethodName(), correlationId, request.clientVersion());

        ServerCall<ReqT, RespT> detailed = new ForwardingServerCall.SimpleForwardingServerCall<>(call) {
            @Override
            public void close(Status status, Metadata trailers) {
                Status closing = status;
                if (!status.isOk() && !trailers.containsKey(GrpcErrors.STATUS_DETAILS_KEY)) {
                    StatusRuntimeException withDetail;
                    try (CredentialScrubber.RequestScope ignored = CredentialScrubber.openRequest(secrets)) {
                        withDetail = GrpcErrors.status(status.getCode(),
                                GrpcErrors.businessCodeFor(status.getCode()), "Status",
                                describe(status, correlationId), correlationId, Map.of());
                    }
                    closing = withDetail.getStatus();
                    trailers.merge(withDetail.getTrailers());
                }
                LOG.debug("call ended: {} correlation_id={} status={}",
                        request.fullMethodName(), correlationId, closing.getCode());
                super.close(closing, trailers);
            }
        };

        Context context = Context.current().withValue(RequestContext.KEY, request);
        /*
         * Contexts.interceptCall attaches this context around every callback
         * of the call, so it is the Context.current() request code would see,
         * and it shares the call's cancellation and deadline.  One bridge per
         * call; it is bound to the thread only while a callback runs.
         */
        RequestCancellation cancellation = new GrpcCancellation(context);
        ServerCall.Listener<ReqT> delegate = Contexts.interceptCall(context, detailed, headers, next);
        return new ForwardingServerCallListener.SimpleForwardingServerCallListener<>(delegate) {
            @Override
            public void onMessage(ReqT message) {
                if (message instanceof Message proto) {
                    RequestSecrets.collect(proto, secrets);
                }
                try (RequestCancellation.Scope bound = RequestCancellation.bind(cancellation);
                     CredentialScrubber.RequestScope ignored = CredentialScrubber.openRequest(secrets)) {
                    if (LOG.isDebugEnabled() && message instanceof Message proto) {
                        LOG.debug("call request: {} correlation_id={} message={{}}",
                                request.fullMethodName(), correlationId,
                                TextFormat.printer().shortDebugString(RequestSecrets.redact(proto)));
                    }
                    super.onMessage(message);
                }
            }

            @Override
            public void onHalfClose() {
                try (RequestCancellation.Scope bound = RequestCancellation.bind(cancellation);
                     CredentialScrubber.RequestScope ignored = CredentialScrubber.openRequest(secrets)) {
                    super.onHalfClose();
                }
            }

            @Override
            public void onCancel() {
                try (RequestCancellation.Scope bound = RequestCancellation.bind(cancellation);
                     CredentialScrubber.RequestScope ignored = CredentialScrubber.openRequest(secrets)) {
                    super.onCancel();
                }
            }

            @Override
            public void onComplete() {
                try (RequestCancellation.Scope bound = RequestCancellation.bind(cancellation);
                     CredentialScrubber.RequestScope ignored = CredentialScrubber.openRequest(secrets)) {
                    super.onComplete();
                }
            }

            @Override
            public void onReady() {
                try (RequestCancellation.Scope bound = RequestCancellation.bind(cancellation);
                     CredentialScrubber.RequestScope ignored = CredentialScrubber.openRequest(secrets)) {
                    super.onReady();
                }
            }
        };
    }

    /*
     * A call's gRPC Context as a RequestCancellation.  A client's cancel and a
     * passed deadline both cancel the context; Contexts.statusFromCancelled
     * tells them apart the way gRPC itself does.  Listeners run on the thread
     * that cancels, and the gRPC context drops them when it is cancelled or
     * the call ends; Scope.close() drops one sooner.
     */
    static final class GrpcCancellation extends RequestCancellation {
        private final Context context;

        GrpcCancellation(Context context) {
            this.context = context;
        }

        @Override
        public boolean isCancelled() {
            return context.isCancelled();
        }

        @Override
        public boolean isDeadlineExceeded() {
            Status status = Contexts.statusFromCancelled(context);
            return status != null && status.getCode() == Status.Code.DEADLINE_EXCEEDED;
        }

        @Override
        public Scope addListener(Runnable listener) {
            Context.CancellationListener cancelled = ignored -> listener.run();
            context.addListener(cancelled, Runnable::run);
            return () -> context.removeListener(cancelled);
        }
    }

    /*
     * A status raised without a description -- an exception passed to
     * onError, say, which gRPC turns into UNKNOWN -- still has to tell the
     * client something; its cause never leaves the process.
     */
    private static String describe(Status status, String correlationId) {
        if (status.getDescription() != null && !status.getDescription().isBlank()) {
            return status.getDescription();
        }
        if (status.getCause() != null) {
            LOG.error("call failed; correlation_id={}", correlationId, status.getCause());
        }
        return status.getCode() + " (correlation_id=" + correlationId + ")";
    }
}
