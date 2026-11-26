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
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;

/** The answer of an RPC the agent does not carry yet. */
final class Unimplemented {
    private Unimplemented() {
    }

    /**
     * UNIMPLEMENTED, naming the RPC, so the client's error says which
     * operation this agent cannot do rather than that something failed.
     */
    static StatusRuntimeException status(MethodDescriptor<?, ?> method) {
        return Status.UNIMPLEMENTED
                .withDescription(method.getFullMethodName()
                        + " is not implemented by this datalake agent yet")
                .asRuntimeException();
    }

    static <T> void answer(MethodDescriptor<?, ?> method, StreamObserver<T> observer) {
        observer.onError(status(method));
    }

    /** For a client-streaming RPC: refuse at once, and ignore whatever the client still sends. */
    static <ReqT, RespT> StreamObserver<ReqT> answerStream(MethodDescriptor<?, ?> method,
                                                           StreamObserver<RespT> observer) {
        observer.onError(status(method));
        return new StreamObserver<>() {
            @Override
            public void onNext(ReqT value) {
            }

            @Override
            public void onError(Throwable t) {
            }

            @Override
            public void onCompleted() {
            }
        };
    }
}
