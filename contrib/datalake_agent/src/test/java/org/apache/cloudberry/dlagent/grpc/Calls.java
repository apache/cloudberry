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

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptors;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.MetadataUtils;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import org.apache.cloudberry.dlagent.proto.ErrorDetail;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** Client-side helpers shared by the gRPC tests. */
final class Calls {
    private Calls() {
    }

    /** How a call ended: status, trailers, and the headers if any were sent. */
    record Outcome(Status status, Metadata headers, Metadata trailers) {
        ErrorDetail detail() {
            com.google.rpc.Status rich = StatusProto.fromStatusAndTrailers(status, trailers);
            if (rich == null || rich.getDetailsCount() != 1) {
                throw new AssertionError("expected exactly one ErrorDetail, got " + rich);
            }
            Any any = rich.getDetails(0);
            try {
                return any.unpack(ErrorDetail.class);
            } catch (InvalidProtocolBufferException e) {
                throw new AssertionError(e);
            }
        }

        /** The version metadata, wherever the server put it. */
        String metadata(Metadata.Key<String> key) {
            String value = headers == null ? null : headers.get(key);
            return value != null ? value : trailers.get(key);
        }
    }

    /** The one ErrorDetail a failed blocking call carries. */
    static ErrorDetail detailOf(io.grpc.StatusRuntimeException e) {
        return new Outcome(e.getStatus(), null,
                e.getTrailers() == null ? new Metadata() : e.getTrailers()).detail();
    }

    static Channel withClientVersion(Channel channel, String version) {
        Metadata extra = new Metadata();
        extra.put(RequestContextInterceptor.CLIENT_VERSION_KEY, version);
        return ClientInterceptors.intercept(channel, MetadataUtils.newAttachHeadersInterceptor(extra));
    }

    static Channel withMetadata(Channel channel, Metadata extra) {
        return ClientInterceptors.intercept(channel, MetadataUtils.newAttachHeadersInterceptor(extra));
    }

    /**
     * Sends the request type's default instance on any kind of method --
     * unary, server-, client- or bidi-streaming -- and waits for the end.
     */
    static Outcome call(Channel channel, MethodDescriptor<?, ?> method) {
        return call(channel, method, null);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    static Outcome call(Channel channel, MethodDescriptor<?, ?> method, Object request) {
        MethodDescriptor<Object, Object> m = (MethodDescriptor) method;
        Object message = request != null ? request
                : ((MethodDescriptor.PrototypeMarshaller<?>) m.getRequestMarshaller()).getMessagePrototype();
        CompletableFuture<Outcome> done = new CompletableFuture<>();
        ClientCall<Object, Object> call = channel.newCall(m, CallOptions.DEFAULT.withDeadlineAfter(10, TimeUnit.SECONDS));
        Metadata[] headers = new Metadata[1];
        call.start(new ClientCall.Listener<>() {
            @Override
            public void onHeaders(Metadata h) {
                headers[0] = h;
            }

            @Override
            public void onClose(Status status, Metadata trailers) {
                done.complete(new Outcome(status, headers[0], trailers));
            }
        }, new Metadata());
        call.request(Integer.MAX_VALUE);
        call.sendMessage(message);
        call.halfClose();
        try {
            return done.get(15, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new AssertionError("call did not end: " + method.getFullMethodName(), e);
        }
    }

    static Message prototype(MethodDescriptor<?, ?> method) {
        return (Message) ((MethodDescriptor.PrototypeMarshaller<?>) method.getRequestMarshaller())
                .getMessagePrototype();
    }
}
