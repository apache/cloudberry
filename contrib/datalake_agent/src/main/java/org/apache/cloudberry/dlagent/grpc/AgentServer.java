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

import io.grpc.BindableService;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.health.v1.HealthCheckResponse.ServingStatus;
import io.grpc.netty.NettyServerBuilder;
import io.grpc.protobuf.services.HealthStatusManager;
import org.apache.cloudberry.dlagent.ParentProcessWatchdog;
import org.apache.cloudberry.dlagent.config.AgentConfig;
import org.apache.cloudberry.dlagent.config.InvalidConfigException;
import org.apache.cloudberry.dlagent.grpc.service.CatalogManagementGrpcService;
import org.apache.cloudberry.dlagent.grpc.service.IcebergCatalogGrpcService;
import org.apache.cloudberry.dlagent.iceberg.FileIOCache;
import org.apache.cloudberry.dlagent.metrics.PrometheusMetrics;
import org.apache.cloudberry.dlagent.proto.CatalogManagementServiceGrpc;
import org.apache.cloudberry.dlagent.proto.IcebergCatalogServiceGrpc;
import org.apache.cloudberry.dlagent.security.BearerTokenInterceptor;
import org.apache.cloudberry.dlagent.security.TokenFileProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

/**
 * The agent's gRPC server: bind, then become ready.  Two steps, so that a
 * client that connects while the agent is starting finds a server that
 * tells it to wait, rather than no server at all.
 *
 * <ol>
 * <li><b>Listen.</b>  Every service is registered and the endpoint bound,
 *     with health NOT_SERVING.  The business services are already built:
 *     Main composes them before this.  An agent given --parent.pid must be
 *     that process's child, or nothing is bound.
 * <li><b>Become ready.</b>  The parent-process watchdog starts and health
 *     flips to SERVING.  Only now is a business call served.
 * </ol>
 *
 * A client that connects in between gets NOT_SERVING from health, and any
 * other call is answered UNAVAILABLE "dlagent is not ready" by the readiness
 * gate, without reaching a service.  datalake_fdw retries exactly that
 * answer, because the call provably did not run.  The gate closes again when
 * shutdown begins.
 */
public final class AgentServer {
    private static final Logger LOG = LoggerFactory.getLogger(AgentServer.class);

    /**
     * The description of the readiness gate's UNAVAILABLE.  datalake_fdw's
     * agent client (agent_rpc.cpp, kNotReadyDescription) retries a call refused
     * with exactly this text; any other UNAVAILABLE may have run and is not
     * replayed.  Change both or neither.
     */
    public static final String NOT_READY_DESCRIPTION = "dlagent is not ready";

    /** How long shutdown waits for calls in flight before cancelling them. */
    private static final long SHUTDOWN_GRACE_SECONDS = 5;

    private final AgentConfig config;
    private final VersionInfo versionInfo;
    private final IcebergCatalogGrpcService iceberg;
    private final CatalogManagementGrpcService catalogManagement;
    private final FileIOCache fileIoCache;
    private final HealthStatusManager health = new HealthStatusManager();
    private final ThreadPoolExecutor handlerExecutor;
    private final ScheduledExecutorService watchdogExecutor =
            Executors.newSingleThreadScheduledExecutor(daemon("datalake-agent-watchdog"));

    private volatile boolean ready;
    private NettyTransport transport;
    private Server server;
    private PrometheusMetrics metrics;
    private ParentProcessWatchdog watchdog;
    private boolean stopped;

    /**
     * @param catalogManagement null when it is not served
     * @param fileIoCache       the services' FileIO cache, closed once the
     *                          server has stopped
     */
    public AgentServer(AgentConfig config, VersionInfo versionInfo,
                       IcebergCatalogGrpcService iceberg,
                       CatalogManagementGrpcService catalogManagement,
                       FileIOCache fileIoCache) {
        this.config = config;
        this.versionInfo = versionInfo;
        this.iceberg = iceberg;
        this.catalogManagement = catalogManagement;
        this.fileIoCache = fileIoCache;
        this.handlerExecutor = handlerExecutor(config.handlerThreads());
        markNotServing();
    }

    /**
     * The threads handlers run on, bounded.
     *
     * Without an executor grpc-java runs handlers on an unbounded cached pool,
     * and every handler here blocks -- on a catalog, on object storage -- so a
     * burst of calls would be a burst of threads.  The queue is unbounded on
     * purpose: a call beyond the thread count waits for a thread instead of
     * failing, since the client does not retry a rejected call.  Health calls
     * share the pool, so a pool saturated by stalled calls delays a probe too.
     */
    private static ThreadPoolExecutor handlerExecutor(int threads) {
        AtomicInteger n = new AtomicInteger();
        ThreadPoolExecutor executor = new ThreadPoolExecutor(threads, threads,
                60, TimeUnit.SECONDS, new LinkedBlockingQueue<>(),
                r -> daemon("datalake-agent-grpc-" + n.incrementAndGet()).newThread(r));
        // Idle threads go away, so the bound is a ceiling and not a cost.
        executor.allowCoreThreadTimeOut(true);
        return executor;
    }

    private static ThreadFactory daemon(String name) {
        return r -> {
            Thread t = new Thread(r, name);
            // Daemon, so a failure to stop one cannot keep a dead agent alive.
            t.setDaemon(true);
            return t;
        };
    }

    /** Phase one: register everything and bind.  The agent is not ready when this returns. */
    public synchronized void listen() throws IOException {
        if (server != null || stopped) {
            throw new IllegalStateException("the agent has already been started");
        }
        try {
            if (config.parentPid() != null) {
                watchdog = new ParentProcessWatchdog(config.parentPid());
                watchdog.requireParent();
            }
            TokenFileProvider tokens = tokens();
            List<ServerInterceptor> healthInterceptors = healthChain(versionInfo, tokens);
            List<ServerInterceptor> businessInterceptors =
                    businessChain(versionInfo, tokens, () -> ready);
            if (config.metricsEnabled()) {
                metrics = new PrometheusMetrics(config.metricsHost(), config.metricsPort());
                // Metrics count every call, refused ones included, so they go just inside the version headers.
                healthInterceptors.add(healthInterceptors.size() - 1, metrics.interceptor());
                businessInterceptors.add(businessInterceptors.size() - 1, metrics.interceptor());
            }
            transport = NettyTransport.create(config);
            // After the socket's lock: a second agent is told the socket is taken, not the metrics port.
            if (metrics != null) {
                metrics.start();
            }
            NettyServerBuilder builder = transport.builder()
                    .executor(handlerExecutor)
                    .maxInboundMessageSize(config.maxMessageSizeMb() * 1024 * 1024)
                    .addService(ServerInterceptors.intercept(health.getHealthService(), healthInterceptors))
                    .addService(intercept(iceberg, businessInterceptors));
            if (catalogManagement != null) {
                builder.addService(intercept(catalogManagement, businessInterceptors));
            }
            server = builder.build().start();
            transport.applySocketPermissions();
        } catch (IOException | RuntimeException error) {
            shutdown();
            throw error;
        }
        LOG.info("listening on {} (contract version {}, oldest client served {}), max message {} MB, "
                        + "{} handler threads, catalog management {}; health NOT_SERVING until ready",
                endpoint(), versionInfo.serverVersion(), versionInfo.minClientVersion(),
                config.maxMessageSizeMb(), config.handlerThreads(),
                catalogManagement != null ? "enabled" : "disabled");
    }

    /** Phase two: everything that has to work before a request may be served. */
    public synchronized void becomeReady() {
        if (server == null || stopped) {
            throw new IllegalStateException("the agent is not listening");
        }
        startParentWatchdog();
        ready = true;
        health.setStatus(IcebergCatalogServiceGrpc.SERVICE_NAME, ServingStatus.SERVING);
        if (catalogManagement != null) {
            health.setStatus(CatalogManagementServiceGrpc.SERVICE_NAME, ServingStatus.SERVING);
        }
        health.setStatus(HealthStatusManager.SERVICE_NAME_ALL_SERVICES, ServingStatus.SERVING);
        long sinceJvmStart = System.currentTimeMillis()
                - ManagementFactory.getRuntimeMXBean().getStartTime();
        LOG.info("SERVING {} ms after JVM start", sinceJvmStart);
    }

    /*
     * Without it a dead datalake proxy would leave this JVM behind, and the
     * restarted proxy would start another.
     */
    private void startParentWatchdog() {
        if (watchdog == null) {
            // Started by hand or by a test rather than by the proxy: run, but say so.
            LOG.warn("no --{} given, the parent-process watchdog is disabled", AgentConfig.PARENT_PID);
            return;
        }
        ParentProcessWatchdog watchdog = this.watchdog;
        watchdogExecutor.scheduleAtFixedRate(() -> {
            try {
                watchdog.checkOnce();
            } catch (RuntimeException e) {
                LOG.error("parent-process watchdog tick failed", e);
            }
        }, 1, 1, TimeUnit.SECONDS);
        Runtime.getRuntime().addShutdownHook(new Thread(watchdog::shutdown, "datalake-agent-watchdog-stop"));
    }

    /**
     * Answers a business call with UNAVAILABLE {@link #NOT_READY_DESCRIPTION}
     * while the agent is not ready: before {@link #becomeReady} and once
     * shutdown has begun.  Health has no gate; it is how a client tells this
     * window apart.
     */
    static ServerInterceptor readinessGate(BooleanSupplier ready) {
        return new ServerInterceptor() {
            @Override
            public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                    ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
                if (ready.getAsBoolean()) {
                    return next.startCall(call, headers);
                }
                call.close(Status.UNAVAILABLE.withDescription(NOT_READY_DESCRIPTION), new Metadata());
                return new ServerCall.Listener<ReqT>() {
                };
            }
        };
    }

    public void awaitTermination() throws InterruptedException {
        Server s;
        synchronized (this) {
            s = server;
        }
        if (s != null) {
            s.awaitTermination();
        }
    }

    /** The addresses actually bound; with TCP port 0, the port picked. */
    public synchronized List<? extends SocketAddress> listenAddresses() {
        return server == null ? List.of() : server.getListenSockets();
    }

    public synchronized boolean hasTcpListener() {
        boolean grpcTcp = server != null && server.getListenSockets().stream()
                .anyMatch(InetSocketAddress.class::isInstance);
        return grpcTcp || metrics != null && metrics.hasListener();
    }

    public synchronized boolean isServiceRegistered(String serviceName) {
        return server != null && server.getServices().stream()
                .anyMatch(service -> service.getServiceDescriptor().getName().equals(serviceName));
    }

    /** The executor handlers run on.  Visible for tests. */
    ThreadPoolExecutor executor() {
        return handlerExecutor;
    }

    private TokenFileProvider tokens() {
        if (config.transportMode() != AgentConfig.TransportMode.TCP) {
            return null;
        }
        try {
            return new TokenFileProvider(config.bearerTokenFile());
        } catch (IllegalStateException e) {
            throw new InvalidConfigException(e.getMessage(), e);
        }
    }

    /*
     * ServerInterceptors.intercept calls the last interceptor in a list
     * first, so each list below reads innermost to outermost.  Health skips
     * the client version check -- it is how a client of any version learns
     * the versions -- but not the token: over TCP an unauthenticated caller is
     * refused with UNAUTHENTICATED (carrying version metadata and an
     * ErrorDetail from the outer interceptors).
     */
    static List<ServerInterceptor> healthChain(VersionInfo versionInfo, TokenFileProvider tokens) {
        List<ServerInterceptor> chain = new ArrayList<>();
        if (tokens != null) {
            chain.add(new BearerTokenInterceptor(tokens));
        }
        chain.add(new RequestContextInterceptor());
        chain.add(new VersionInterceptor(versionInfo));
        return chain;
    }

    /*
     * The readiness gate sits inside the bearer token, so an unauthenticated
     * caller does not even learn whether the agent is ready, and outside
     * everything that acts on the call.
     */
    static List<ServerInterceptor> businessChain(VersionInfo versionInfo, TokenFileProvider tokens,
                                                 BooleanSupplier ready) {
        List<ServerInterceptor> chain = new ArrayList<>();
        chain.add(new ExceptionInterceptor());
        chain.add(new ClientVersionInterceptor(versionInfo));
        chain.add(readinessGate(ready));
        chain.addAll(healthChain(versionInfo, tokens));
        return chain;
    }

    private static ServerServiceDefinition intercept(BindableService service,
                                                     List<ServerInterceptor> interceptors) {
        return ServerInterceptors.intercept(service, interceptors);
    }

    private void markNotServing() {
        health.setStatus(HealthStatusManager.SERVICE_NAME_ALL_SERVICES, ServingStatus.NOT_SERVING);
        health.setStatus(IcebergCatalogServiceGrpc.SERVICE_NAME, ServingStatus.NOT_SERVING);
        health.setStatus(CatalogManagementServiceGrpc.SERVICE_NAME, ServingStatus.NOT_SERVING);
    }

    private String endpoint() {
        return config.transportMode() == AgentConfig.TransportMode.UDS
                ? "unix:" + config.udsPath()
                : "tcp+tls:" + listenAddresses();
    }

    /**
     * Stops serving: health and the gate go back to not ready, calls in
     * flight get {@value #SHUTDOWN_GRACE_SECONDS} seconds, then the rest is
     * cancelled.  Safe to call more than once and from any thread.
     */
    public synchronized void shutdown() {
        if (stopped) {
            return;
        }
        stopped = true;
        ready = false;
        markNotServing();
        watchdogExecutor.shutdownNow();
        if (server != null) {
            server.shutdown();
            /*
             * Calls in flight still post work to the handler executor, so it
             * may only stop once the server has.
             */
            try {
                if (!server.awaitTermination(SHUTDOWN_GRACE_SECONDS, TimeUnit.SECONDS)) {
                    server.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                server.shutdownNow();
            }
        }
        handlerExecutor.shutdown();
        if (transport != null) {
            transport.close();
        }
        if (metrics != null) {
            metrics.close();
        }
        fileIoCache.close();
    }
}
