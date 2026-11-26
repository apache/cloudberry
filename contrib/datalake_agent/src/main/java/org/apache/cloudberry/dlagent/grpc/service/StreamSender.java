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

import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

import java.util.Iterator;

/**
 * Sends a server stream as fast as the client reads it, and no faster.
 *
 * A plan is produced a batch at a time from Iceberg's manifests.  Pushed out
 * regardless, a plan the client reads slowly would pile up in gRPC's buffers
 * and the whole of it would sit in the agent's heap; sending only while the
 * call is ready keeps one batch in flight beyond what the transport holds.
 * The source is closed when the stream ends, fails or is cancelled -- a
 * client's fragment_iter_close cancels a stream it stops reading -- so the
 * manifest readers and the FileIO lease behind it are always returned.
 *
 * gRPC runs one call's callbacks one at a time, so the ready handler, the
 * cancel handler and the first drain never overlap.
 */
final class StreamSender<T> {
    private final ServerCallStreamObserver<T> call;
    private final Iterator<T> source;
    private final AutoCloseable resource;
    private boolean done;

    private StreamSender(ServerCallStreamObserver<T> call, Iterator<T> source, AutoCloseable resource) {
        this.call = call;
        this.source = source;
        this.resource = resource;
    }

    static <T> void send(StreamObserver<T> observer, Iterator<T> source, AutoCloseable resource) {
        StreamSender<T> sender = new StreamSender<>((ServerCallStreamObserver<T>) observer, source,
                resource);
        sender.call.setOnCancelHandler(sender::finish);
        sender.call.setOnReadyHandler(sender::drain);
        sender.drain();
    }

    private void drain() {
        if (done) {
            return;
        }
        try {
            while (!done && call.isReady()) {
                if (!source.hasNext()) {
                    finish();
                    call.onCompleted();
                    return;
                }
                call.onNext(source.next());
            }
        } catch (RuntimeException | Error failure) {
            // The exception interceptor closes the call with its ErrorDetail.
            finish();
            throw failure;
        }
    }

    private void finish() {
        if (done) {
            return;
        }
        done = true;
        try {
            resource.close();
        } catch (Exception ignored) {
            // Returning readers and a lease; the stream's outcome is already decided.
        }
    }
}
