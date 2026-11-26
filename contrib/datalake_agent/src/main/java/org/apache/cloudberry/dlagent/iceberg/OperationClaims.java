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

import java.time.Clock;
import java.time.Duration;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Claims on operation ids, so that a request sent twice is applied once.
 *
 * A statement's dispatcher gives each change it asks for an operation_id and
 * sends the same id again when it retries -- after a timeout, say, when it
 * cannot know whether the first attempt ran.  The claim is keyed on the table
 * (by UUID, which survives a rename and changes when a name is reused) and the
 * id.  The first request with a key runs; one that arrives while it runs
 * waits for it and is given the same answer; one that arrives afterwards is
 * given the stored answer.  A request that reuses an id with a different
 * payload is refused: that is a client bug, and answering with the first
 * payload's result would hide it.
 *
 * The answer also depends on the version of the table the change was staged
 * against.  A claim for the same id against a newer version is not a retry of
 * the first one -- the caller's commit of the first lost a race and it is
 * staging again -- so it replaces the claim and runs.
 *
 * A CreateTable has no table yet, so its claim is keyed on the table location
 * instead, and is held by one create at a time whatever its id (runCreate).
 * The caller gives the location in one spelling for every spelling of it
 * (Locations.canonical), or two spellings of one place would be two claims.
 *
 * An answer is kept after its run ends, and a later copy of the request is
 * given it only once the caller's check says it still holds -- that the file
 * it names is still there, say, and not purged since.  One that no longer
 * holds is dropped, and the copy runs as a new request.
 *
 * This is the in-process half, and it is only a gate: it keeps two copies of
 * one request from doing the work twice at the same time.  What makes a retry
 * safe across an agent restart is that a staged file's name is derived from
 * the same key (IcebergTables), so the second attempt finds the first one's
 * file instead of writing another.  The map is bounded and its entries
 * expire, which is safe for the same reason.
 */
public final class OperationClaims {
    static final int DEFAULT_MAX_ENTRIES = 10_000;
    static final Duration DEFAULT_RETENTION = Duration.ofMinutes(10);

    private final int maxEntries;
    private final long retentionMillis;
    private final Clock clock;
    private final LinkedHashMap<Key, Claim> claims = new LinkedHashMap<>(16, 0.75f, true);

    public OperationClaims() {
        this(DEFAULT_MAX_ENTRIES, DEFAULT_RETENTION, Clock.systemUTC());
    }

    OperationClaims(int maxEntries, Duration retention, Clock clock) {
        this.maxEntries = maxEntries;
        this.retentionMillis = retention.toMillis();
        this.clock = clock;
    }

    /**
     * Runs {@code work} under the claim for (tableUuid, operationId), or
     * returns what the run that holds it produced.
     */
    public <T> T run(String tableUuid, String operationId, String fingerprint, String base,
                     Supplier<T> work) {
        return run(tableUuid, operationId, fingerprint, base, work, answer -> true);
    }

    /**
     * As run(), giving a finished run's answer only while {@code stillHolds}
     * says it does.
     */
    public <T> T run(String tableUuid, String operationId, String fingerprint, String base,
                     Supplier<T> work, Predicate<? super T> stillHolds) {
        Key key = new Key(tableUuid, operationId);
        while (true) {
            Claim claim;
            boolean owner = false;
            boolean finished;
            synchronized (this) {
                long now = clock.millis();
                expire(now, false);
                claim = claims.get(key);
                if (claim != null && !claim.fingerprint.equals(fingerprint)) {
                    throw AgentException.invalidArgument("operation_id " + operationId
                            + " was already used for a different change to this table");
                }
                if (claim == null || !claim.base.equals(base)) {
                    claim = new Claim(operationId, fingerprint, base, now);
                    claims.put(key, claim);
                    expire(now, true);
                    owner = true;
                }
                finished = claim.result.isDone();
            }
            if (owner) {
                return runOwned(key, claim, work);
            }
            T answer = claim.await();
            if (!finished || stillHolds.test(answer)) {
                return answer;
            }
            forget(key, claim);
        }
    }

    /**
     * Runs a CreateTable's {@code work} under the claim on its table location,
     * which one create holds at a time, whatever its operation_id.
     *
     * A create with the operation_id and payload of the one holding the claim
     * is a copy of it, and is answered as run() answers one.  Any other --
     * another operation_id, or none -- waits until the holder is done and then
     * runs, so that it finds the table the holder made instead of writing a
     * second one beside it.  The claim is this process's: it does not keep
     * apart two agents that create at one location at the same moment.
     */
    public <T> T runCreate(String tableLocation, String operationId, String fingerprint,
                           Supplier<T> work) {
        return runCreate(tableLocation, operationId, fingerprint, work, answer -> true);
    }

    /**
     * As runCreate(), giving a finished create's answer to a copy only
     * while {@code stillHolds} says it does.
     */
    public <T> T runCreate(String tableLocation, String operationId, String fingerprint,
                           Supplier<T> work, Predicate<? super T> stillHolds) {
        Key key = new Key("create:" + tableLocation, "");
        while (true) {
            Claim claim;
            boolean owner = false;
            boolean copy;
            boolean finished;
            synchronized (this) {
                long now = clock.millis();
                expire(now, false);
                claim = claims.get(key);
                copy = claim != null && !operationId.isEmpty() && claim.operationId.equals(operationId);
                if (copy && !claim.fingerprint.equals(fingerprint)) {
                    throw AgentException.invalidArgument("operation_id " + operationId
                            + " was already used for a different change to this table");
                }
                if (claim == null || !copy && claim.result.isDone()) {
                    claim = new Claim(operationId, fingerprint, "", now);
                    claims.put(key, claim);
                    expire(now, true);
                    owner = true;
                }
                finished = claim.result.isDone();
            }
            if (owner) {
                return runOwned(key, claim, work);
            }
            if (copy) {
                T answer = claim.await();
                if (!finished || stillHolds.test(answer)) {
                    return answer;
                }
                forget(key, claim);
                continue;
            }
            claim.awaitEnd();
        }
    }

    /* Drops a finished claim whose answer no longer holds, unless another has replaced it. */
    private synchronized void forget(Key key, Claim claim) {
        claims.remove(key, claim);
    }

    private <T> T runOwned(Key key, Claim claim, Supplier<T> work) {
        try {
            T result = work.get();
            claim.result.complete(result);
            return result;
        } catch (RuntimeException | Error failure) {
            /*
             * Nothing was staged, so remove the claim before releasing waiters:
             * the next attempt runs rather than being handed this failure, while
             * current waiters receive it.
             */
            synchronized (this) {
                claims.remove(key, claim);
            }
            claim.result.completeExceptionally(failure);
            throw failure;
        }
    }

    synchronized int size() {
        return claims.size();
    }

    private void expire(long now, boolean evictExcess) {
        Iterator<Map.Entry<Key, Claim>> it = claims.entrySet().iterator();
        while (it.hasNext()) {
            Claim claim = it.next().getValue();
            // Never evict an in-flight claim: doing so would let a duplicate run concurrently.
            if (!claim.result.isDone()) {
                continue;
            }
            boolean old = now - claim.createdAt >= retentionMillis;
            if (old || (evictExcess && claims.size() > maxEntries)) {
                it.remove();
            }
        }
    }

    /* scope is the table's UUID, or for a create its location; operationId is empty for a create. */
    private record Key(String scope, String operationId) {
    }

    private static final class Claim {
        private final String operationId;
        private final String fingerprint;
        private final String base;
        private final long createdAt;
        private final CompletableFuture<Object> result = new CompletableFuture<>();

        private Claim(String operationId, String fingerprint, String base, long createdAt) {
            this.operationId = operationId;
            this.fingerprint = fingerprint;
            this.base = base;
            this.createdAt = createdAt;
        }

        /*
         * Waits for the owner's answer, or until the waiting request is
         * cancelled: a client that gave up must not hold a thread until
         * someone else's work ends.
         */
        @SuppressWarnings("unchecked")
        private <T> T await() {
            return (T) waitFor(result, "the same operation_id");
        }

        /* Waits until the owner is done, however it ends: its answer is another request's. */
        private void awaitEnd() {
            waitFor(result.handle((value, error) -> null), "another create at the same location");
        }

        private static Object waitFor(CompletableFuture<Object> done, String what) {
            RequestCancellation cancellation = RequestCancellation.current();
            if (cancellation.isCancelled()) {
                throw cancelledException(cancellation, what);
            }
            CompletableFuture<Object> wait = new CompletableFuture<>();
            done.whenComplete((value, error) -> {
                if (error != null) {
                    wait.completeExceptionally(error);
                } else {
                    wait.complete(value);
                }
            });
            try (RequestCancellation.Scope listening = cancellation.addListener(
                    () -> wait.completeExceptionally(cancelledException(cancellation, what)))) {
                return wait.get();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted waiting for " + what, interrupted);
            } catch (ExecutionException failed) {
                Throwable cause = failed.getCause();
                if (cause instanceof RuntimeException runtime) {
                    throw runtime;
                }
                if (cause instanceof Error error) {
                    throw error;
                }
                throw new CompletionException(cause);
            }
        }

        private static AgentException cancelledException(RequestCancellation cancellation, String what) {
            return cancellation.isDeadlineExceeded()
                    ? AgentException.deadlineExceeded("the deadline passed while waiting for " + what)
                    : AgentException.cancelled("cancelled while waiting for " + what);
        }
    }
}
