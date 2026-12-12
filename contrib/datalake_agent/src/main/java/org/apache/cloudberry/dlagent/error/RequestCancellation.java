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
package org.apache.cloudberry.dlagent.error;

import java.util.Objects;

/**
 * Whether the request the current thread works for is still wanted.
 *
 * Code that blocks on behalf of a request -- OperationClaims waiting for
 * another copy of the same change -- asks this rather than its transport, so
 * that it stops waiting as soon as the client cancels or its deadline passes.
 * The transport binds the request's cancellation to the thread for as long as
 * it runs request code (grpc/RequestContextInterceptor does, around every
 * listener callback); outside a request, current() is NONE, which is never
 * cancelled.
 */
public abstract class RequestCancellation {
    /** Closing it undoes what returned it; it throws nothing. */
    public interface Scope extends AutoCloseable {
        @Override
        void close();
    }

    private static final Scope NOTHING = () -> { };

    /** No request, or one that cannot be cancelled. */
    public static final RequestCancellation NONE = new RequestCancellation() {
        @Override
        public boolean isCancelled() {
            return false;
        }

        @Override
        public boolean isDeadlineExceeded() {
            return false;
        }

        @Override
        public Scope addListener(Runnable listener) {
            return NOTHING;
        }
    };

    private static final ThreadLocal<RequestCancellation> CURRENT = new ThreadLocal<>();

    /** The cancellation bound to this thread, or NONE. */
    public static RequestCancellation current() {
        RequestCancellation bound = CURRENT.get();
        return bound != null ? bound : NONE;
    }

    /**
     * Binds a cancellation to this thread until the scope is closed, which
     * restores whatever was bound before; a pooled thread keeps nothing.
     */
    public static Scope bind(RequestCancellation cancellation) {
        Objects.requireNonNull(cancellation, "cancellation");
        RequestCancellation previous = CURRENT.get();
        CURRENT.set(cancellation);
        return () -> {
            if (previous == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(previous);
            }
        };
    }

    /** True once the request is cancelled, for whatever reason. */
    public abstract boolean isCancelled();

    /** True when the request was cancelled because its deadline passed. */
    public abstract boolean isDeadlineExceeded();

    /**
     * Runs {@code listener} once when the request is cancelled -- at once,
     * on this thread, if it already is.  Closing the returned scope removes
     * it; a caller that stops waiting must, or the request keeps it.
     */
    public abstract Scope addListener(Runnable listener);
}
