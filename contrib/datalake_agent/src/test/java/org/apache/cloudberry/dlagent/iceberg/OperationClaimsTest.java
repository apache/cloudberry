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
package org.apache.cloudberry.dlagent.iceberg;

import org.apache.cloudberry.dlagent.error.AgentException;
import org.apache.cloudberry.dlagent.error.RequestCancellation;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A request waiting for another copy of the same change stops when it is
 * cancelled, through RequestCancellation alone -- no transport involved.
 */
class OperationClaimsTest {
    /* A cancellation the test cancels by hand. */
    private static final class Manual extends RequestCancellation {
        private final List<Runnable> listeners = new CopyOnWriteArrayList<>();
        private volatile boolean cancelled;
        private volatile boolean deadline;

        void cancel(boolean byDeadline) {
            deadline = byDeadline;
            cancelled = true;
            listeners.forEach(Runnable::run);
        }

        int listeners() {
            return listeners.size();
        }

        @Override
        public boolean isCancelled() {
            return cancelled;
        }

        @Override
        public boolean isDeadlineExceeded() {
            return cancelled && deadline;
        }

        @Override
        public Scope addListener(Runnable listener) {
            listeners.add(listener);
            if (cancelled) {
                listener.run();
            }
            return () -> listeners.remove(listener);
        }
    }

    @Test
    void aWaiterStopsWhenItsRequestIsCancelled() throws Exception {
        OperationClaims claims = new OperationClaims();
        CountDownLatch running = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(3);
        try {
            Future<String> owner = pool.submit(() -> claims.run("t", "op", "f", "base", () -> {
                running.countDown();
                awaitQuietly(release);
                return "owner";
            }));
            assertTrue(running.await(10, TimeUnit.SECONDS));

            Manual cancel = new Manual();
            Manual deadline = new Manual();
            Future<String> cancelled = pool.submit(() -> waitAs(claims, cancel));
            Future<String> timedOut = pool.submit(() -> waitAs(claims, deadline));
            awaitListening(cancel);
            awaitListening(deadline);

            // Both are woken while the owner still runs, each with its own code.
            cancel.cancel(false);
            deadline.cancel(true);
            assertEquals(AgentException.Code.CANCELLED, failure(cancelled).code());
            assertEquals(AgentException.Code.DEADLINE_EXCEEDED, failure(timedOut).code());
            assertFalse(owner.isDone());
            assertEquals(0, cancel.listeners(), "a waiter that stops removes its listener");
            assertEquals(0, deadline.listeners());

            // An already cancelled request does not wait at all.
            assertEquals(AgentException.Code.CANCELLED, failure(pool.submit(() -> waitAs(claims, cancel))).code());

            // The owner is unaffected, and a later duplicate is given its answer.
            release.countDown();
            assertEquals("owner", owner.get(10, TimeUnit.SECONDS));
            assertEquals("owner", waitAs(claims, new Manual()));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    /*
     * A location takes one create at a time.  A copy of the create holding it
     * is given that create's answer; any other create waits until it is done
     * and then runs; a create that is cancelled while it waits stops.
     */
    @Test
    void aLocationTakesOneCreateAtATime() throws Exception {
        OperationClaims claims = new OperationClaims();
        CountDownLatch running = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            Future<String> first = pool.submit(() -> claims.runCreate("loc", "op-a", "f", () -> {
                running.countDown();
                awaitQuietly(release);
                return "first";
            }));
            assertTrue(running.await(10, TimeUnit.SECONDS));

            Manual copyWaits = new Manual();
            Manual otherWaits = new Manual();
            Manual gaveUp = new Manual();
            Future<String> copy = pool.submit(() -> createAs(claims, copyWaits, "op-a", "f", "copy ran"));
            Future<String> other = pool.submit(() -> createAs(claims, otherWaits, "op-b", "g", "other"));
            Future<String> cancelled = pool.submit(() -> createAs(claims, gaveUp, "", "h", "cancelled ran"));
            awaitListening(copyWaits);
            awaitListening(otherWaits);
            awaitListening(gaveUp);

            gaveUp.cancel(true);
            AgentException timedOut = failure(cancelled);
            assertEquals(AgentException.Code.DEADLINE_EXCEEDED, timedOut.code());
            assertTrue(timedOut.getMessage().contains("another create at the same location"),
                    timedOut.getMessage());
            assertFalse(other.isDone(), "another create waits while the first one runs");

            release.countDown();
            assertEquals("first", first.get(10, TimeUnit.SECONDS));
            assertEquals("first", copy.get(10, TimeUnit.SECONDS));
            assertEquals("other", other.get(10, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    /*
     * A kept answer is given to a later copy only while the caller's check
     * says it holds; one that no longer does is dropped, and the copy runs.
     */
    @Test
    void aKeptAnswerThatNoLongerHoldsIsRunAgain() {
        OperationClaims claims = new OperationClaims();
        java.util.concurrent.atomic.AtomicInteger runs = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicBoolean holds = new java.util.concurrent.atomic.AtomicBoolean(true);
        java.util.function.Supplier<String> work = () -> "run " + runs.incrementAndGet();
        assertEquals("run 1", claims.run("t", "op", "f", "base", work, answer -> holds.get()));
        assertEquals("run 1", claims.run("t", "op", "f", "base", work, answer -> holds.get()));
        holds.set(false);
        assertEquals("run 2", claims.run("t", "op", "f", "base", work, answer -> holds.get()));
        assertEquals(1, claims.size());

        holds.set(true);
        assertEquals("run 3", claims.runCreate("loc", "op", "f", work, answer -> holds.get()));
        assertEquals("run 3", claims.runCreate("loc", "op", "f", work, answer -> holds.get()));
        holds.set(false);
        assertEquals("run 4", claims.runCreate("loc", "op", "f", work, answer -> holds.get()));
    }

    @Test
    void bindRestoresWhatWasBound() {
        assertSame(RequestCancellation.NONE, RequestCancellation.current());
        Manual outer = new Manual();
        Manual inner = new Manual();
        try (RequestCancellation.Scope a = RequestCancellation.bind(outer)) {
            try (RequestCancellation.Scope b = RequestCancellation.bind(inner)) {
                assertSame(inner, RequestCancellation.current());
            }
            assertSame(outer, RequestCancellation.current());
        }
        assertSame(RequestCancellation.NONE, RequestCancellation.current());
    }

    /* Runs a duplicate of ("t", "op") with this cancellation bound, as the transport would. */
    private static String waitAs(OperationClaims claims, RequestCancellation cancellation) {
        try (RequestCancellation.Scope bound = RequestCancellation.bind(cancellation)) {
            return claims.run("t", "op", "f", "base", () -> "duplicate ran");
        }
    }

    /* Runs a create at "loc" with this cancellation bound. */
    private static String createAs(OperationClaims claims, RequestCancellation cancellation,
                                   String operationId, String fingerprint, String answer) {
        try (RequestCancellation.Scope bound = RequestCancellation.bind(cancellation)) {
            return claims.runCreate("loc", operationId, fingerprint, () -> answer);
        }
    }

    private static void awaitListening(Manual cancellation) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (cancellation.listeners() == 0 && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertEquals(1, cancellation.listeners(), "the duplicate never started waiting");
    }

    private static AgentException failure(Future<String> waiter) {
        ExecutionException failed = assertThrows(ExecutionException.class,
                () -> waiter.get(10, TimeUnit.SECONDS));
        return assertInstanceOf(AgentException.class, failed.getCause());
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
