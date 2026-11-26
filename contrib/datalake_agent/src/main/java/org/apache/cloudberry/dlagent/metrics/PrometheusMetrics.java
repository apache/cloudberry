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
package org.apache.cloudberry.dlagent.metrics;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.grpc.ForwardingServerCall;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;

import java.io.IOException;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryUsage;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.LongAdder;

/**
 * Per-RPC counts and durations, and a few JVM gauges, in Prometheus text
 * format at http://host:port/metrics.
 *
 * Off unless dlagent.metrics.enabled is set: it is a second listener, plain
 * HTTP with no authentication, which is also why AgentConfig holds it to a
 * loopback address.  It uses the JDK's own HTTP server, so turning it on
 * adds no dependency.
 */
public final class PrometheusMetrics implements AutoCloseable {
    private final String host;
    private final int port;
    private final Map<Key, RpcMetric> rpc = new ConcurrentHashMap<>();
    private HttpServer server;
    // HttpServer.stop leaves an executor it was given running.
    private ExecutorService executor;

    public PrometheusMetrics(String host, int port) {
        this.host = host;
        this.port = port;
    }

    public synchronized void start() throws IOException {
        if (server != null) {
            return;
        }
        server = HttpServer.create(new InetSocketAddress(host, port), 0);
        server.createContext("/metrics", this::scrape);
        executor = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "datalake-agent-metrics");
            thread.setDaemon(true);
            return thread;
        });
        server.setExecutor(executor);
        server.start();
    }

    /** The port listened on, the one the system picked if it was given 0. */
    public synchronized int port() {
        return server == null ? port : server.getAddress().getPort();
    }

    /** Whether its scrape thread is stopped.  Visible for tests. */
    synchronized boolean stopped() {
        return executor == null || executor.isShutdown();
    }

    public ServerInterceptor interceptor() {
        return new ServerInterceptor() {
            @Override
            public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                    ServerCall<ReqT, RespT> call, Metadata headers,
                    ServerCallHandler<ReqT, RespT> next) {
                long start = System.nanoTime();
                String method = call.getMethodDescriptor().getFullMethodName();
                ServerCall<ReqT, RespT> measuring =
                        new ForwardingServerCall.SimpleForwardingServerCall<>(call) {
                            @Override
                            public void close(Status status, Metadata trailers) {
                                record(method, status.getCode().name(), System.nanoTime() - start);
                                super.close(status, trailers);
                            }
                        };
                return next.startCall(measuring, headers);
            }
        };
    }

    public synchronized boolean hasListener() {
        return server != null;
    }

    void record(String method, String code, long nanos) {
        RpcMetric metric = rpc.computeIfAbsent(new Key(method, code), ignored -> new RpcMetric());
        metric.count.increment();
        metric.nanos.add(nanos);
    }

    String render() {
        StringBuilder out = new StringBuilder(4096);
        out.append("# HELP dlagent_rpc_requests_total Completed RPC calls by method and status code.\n")
                .append("# TYPE dlagent_rpc_requests_total counter\n");
        rpc.forEach((key, metric) -> out.append("dlagent_rpc_requests_total{method=\"")
                .append(escape(key.method)).append("\",code=\"").append(escape(key.code))
                .append("\"} ").append(metric.count.sum()).append('\n'));
        out.append("# HELP dlagent_rpc_duration_seconds RPC wall-clock duration.\n")
                .append("# TYPE dlagent_rpc_duration_seconds summary\n");
        rpc.forEach((key, metric) -> {
            String labels = "{method=\"" + escape(key.method) + "\",code=\""
                    + escape(key.code) + "\"}";
            out.append("dlagent_rpc_duration_seconds_count").append(labels).append(' ')
                    .append(metric.count.sum()).append('\n');
            out.append("dlagent_rpc_duration_seconds_sum").append(labels).append(' ')
                    .append(metric.nanos.sum() / 1_000_000_000.0d).append('\n');
        });

        MemoryUsage heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
        MemoryUsage nonHeap = ManagementFactory.getMemoryMXBean().getNonHeapMemoryUsage();
        out.append("# TYPE jvm_memory_used_bytes gauge\n")
                .append("jvm_memory_used_bytes{area=\"heap\"} ").append(heap.getUsed()).append('\n')
                .append("jvm_memory_used_bytes{area=\"nonheap\"} ").append(nonHeap.getUsed()).append('\n')
                .append("# TYPE jvm_threads_live_threads gauge\n")
                .append("jvm_threads_live_threads ")
                .append(ManagementFactory.getThreadMXBean().getThreadCount()).append('\n')
                .append("# TYPE jvm_gc_collection_seconds counter\n");
        for (GarbageCollectorMXBean gc : ManagementFactory.getGarbageCollectorMXBeans()) {
            out.append("jvm_gc_collection_seconds{gc=\"").append(escape(gc.getName()))
                    .append("\"} ").append(Math.max(0, gc.getCollectionTime()) / 1000.0d).append('\n');
        }
        return out.toString();
    }

    private void scrape(HttpExchange exchange) throws IOException {
        if (!"GET".equals(exchange.getRequestMethod())) {
            exchange.sendResponseHeaders(405, -1);
            exchange.close();
            return;
        }
        byte[] body = render().getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
        exchange.sendResponseHeaders(200, body.length);
        exchange.getResponseBody().write(body);
        exchange.close();
    }

    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
    }

    @Override
    public synchronized void close() {
        if (server != null) {
            server.stop(0);
            server = null;
        }
        if (executor != null) {
            executor.shutdownNow();
        }
    }

    private record Key(String method, String code) { }

    private static final class RpcMetric {
        private final LongAdder count = new LongAdder();
        private final LongAdder nanos = new LongAdder();
    }
}
