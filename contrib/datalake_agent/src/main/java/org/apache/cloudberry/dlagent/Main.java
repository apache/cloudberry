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
package org.apache.cloudberry.dlagent;

import com.google.inject.Guice;
import com.google.inject.Injector;
import org.apache.cloudberry.dlagent.config.AgentConfig;
import org.apache.cloudberry.dlagent.config.DlConfig;
import org.apache.cloudberry.dlagent.config.InvalidConfigException;
import org.apache.cloudberry.dlagent.grpc.AgentModule;
import org.apache.cloudberry.dlagent.grpc.AgentServer;
import org.apache.cloudberry.dlagent.grpc.VersionInfo;
import org.apache.cloudberry.dlagent.grpc.service.CatalogManagementGrpcService;
import org.apache.cloudberry.dlagent.grpc.service.IcebergCatalogGrpcService;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.jul.Log4jBridgeHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URL;
import java.util.Properties;

/**
 * java -jar datalake-agent.jar [--key=value ...]
 *
 * The composition root, and nothing else: it reads the settings, sets up
 * logging, builds the object graph, and has the server listen and then
 * become ready.  Logging needs the settings, and everything after it logs;
 * the graph is built before anything is bound, so that a service that
 * cannot be built stops the agent before a client can connect.
 * Each --key=value overrides a setting of application.properties; whoever
 * starts the agent passes --logging.file.path at least.
 *
 * Exits 1 when the agent cannot start, 0 when the process that started it
 * (--parent.pid) is gone, and otherwise runs until it is signalled.
 */
public final class Main {
    static {
        /*
         * Guice generates bytecode for fast construction and method
         * interception.  The agent uses neither, and on JDK 17 the generator
         * first probes for an Unsafe method that no longer exists; plain
         * reflection is quicker to start and is all the bindings need.
         */
        if (System.getProperty("guice_bytecode_gen_option") == null) {
            System.setProperty("guice_bytecode_gen_option", "DISABLED");
        }
    }

    /** What logging.config names when nothing overrides it. */
    private static final String DEFAULT_LOGGING_CONFIG = "classpath:log4j2-dlagent.xml";

    /** The system property log4j2-dlagent.xml reads the log directory from. */
    static final String LOG_PATH_PROPERTY = "LOG_PATH";

    private Main() {
    }

    public static void main(String[] args) {
        DlConfig settings;
        try {
            settings = AgentConfig.read(System.getenv(), args);
        } catch (RuntimeException e) {
            // Before logging exists; stderr reaches whoever started the agent.
            System.err.println("datalake agent: cannot read its configuration: " + e.getMessage());
            System.exit(1);
            return;
        }
        String noLog = logPathProblem(settings, System.getProperties());
        if (noLog != null) {
            System.err.println("datalake agent: " + noLog);
            System.exit(1);
            return;
        }
        // Before the first logger: Log4j reads its configuration once, when the first one is created.
        configureLogging(settings, System.getProperties());
        Logger log = LoggerFactory.getLogger(Main.class);

        AgentServer server = null;
        try {
            AgentConfig config = AgentConfig.from(settings);
            server = compose(config, VersionInfo.load());
            // Phase one: bind; health answers NOT_SERVING.
            server.listen();
            // Phase two: only now may a request be served.
            server.becomeReady();

            final AgentServer running = server;
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    running.shutdown();
                } finally {
                    stopLogging();
                }
            }, "datalake-agent-shutdown"));
            server.awaitTermination();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (InvalidConfigException e) {
            log.error("refusing to start: {}", e.getMessage());
            stopAndExit(server);
        } catch (Exception e) {
            // Exit non-zero rather than linger as a socket that can never
            // answer: whoever started the agent can restart a dead process,
            // but has no way to tell that a live one is permanently broken.
            log.error("the datalake agent failed to start", e);
            stopAndExit(server);
        }
    }

    private static void stopAndExit(AgentServer server) {
        if (server != null) {
            server.shutdown();
        }
        stopLogging();
        System.exit(1);
    }

    /**
     * Stops Log4j, once the agent has stopped.  log4j2-dlagent.xml turns off
     * Log4j's own shutdown hook: the JVM runs every hook at once, so Log4j
     * would stop while the agent is still stopping, and whatever went wrong
     * after it -- a socket that could not be removed, say -- would be dropped
     * instead of logged.
     */
    private static void stopLogging() {
        LogManager.shutdown();
    }

    /**
     * Builds the object graph, and the server over it.  Done before the
     * server listens, so a service that cannot be built stops the agent
     * before anything is bound.
     */
    public static AgentServer compose(AgentConfig config, VersionInfo versionInfo) {
        Injector injector = Guice.createInjector(new AgentModule(config, versionInfo));
        return new AgentServer(config, versionInfo,
                injector.getInstance(IcebergCatalogGrpcService.class),
                config.catalogManagementEnabled()
                        ? injector.getInstance(CatalogManagementGrpcService.class) : null);
    }

    /**
     * Why the agent would have nowhere to log, or null.  The packaged default
     * names ${COORDINATOR_DATA_DIRECTORY}/log; with that variable unset the
     * placeholder stays unresolved, and Log4j would write into a directory
     * literally named after it.
     */
    static String logPathProblem(DlConfig settings, Properties properties) {
        if (properties.getProperty(LOG_PATH_PROPERTY) != null) {
            return null;
        }
        String path = settings.get(AgentConfig.LOG_PATH);
        if (path == null || path.isBlank() || path.contains("${")) {
            return "no log directory: pass --" + AgentConfig.LOG_PATH
                    + "=DIR, or set COORDINATOR_DATA_DIRECTORY";
        }
        return null;
    }

    /**
     * Hands Log4j what log4j2-dlagent.xml reads, as system properties: the
     * log directory, the level of the agent's loggers, and the configuration
     * file itself.  A system property already set on the command line is
     * left alone.
     *
     * @param settings   the merged settings
     * @param properties where to set them, the JVM's system properties
     */
    static void configureLogging(DlConfig settings, Properties properties) {
        setIfAbsent(properties, LOG_PATH_PROPERTY, settings.get(AgentConfig.LOG_PATH));
        // The XML reads the level under the setting's own name.
        setIfAbsent(properties, AgentConfig.LOG_LEVEL, settings.get(AgentConfig.LOG_LEVEL));

        String location = settings.get(AgentConfig.LOGGING_CONFIG, DEFAULT_LOGGING_CONFIG);
        if (location.startsWith("classpath:")) {
            URL resource = Main.class.getResource(
                    "/" + location.substring("classpath:".length()).replaceFirst("^/", ""));
            location = resource == null ? null : resource.toString();
        }
        setIfAbsent(properties, "log4j2.configurationFile", location);

        installJulBridge();
    }

    /**
     * Routes java.util.logging, which grpc-java logs through, into Log4j, so
     * that its records reach the log file behind the same credential
     * scrubbing as everything else instead of JUL's console handler.
     *
     * A bridge handler rather than the java.util.logging.manager system
     * property: the property only works if set before anything touches JUL,
     * which a library on the class path can defeat, while the handler can be
     * installed at any time.  propagateLevels copies Log4j's levels onto the
     * JUL loggers, so records Log4j would drop are not even created.
     */
    static void installJulBridge() {
        Log4jBridgeHandler.install(true, null, true);
    }

    private static void setIfAbsent(Properties properties, String key, String value) {
        if (value != null && !value.isEmpty() && properties.getProperty(key) == null) {
            properties.setProperty(key, value);
        }
    }
}
