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

import org.apache.cloudberry.dlagent.config.AgentConfig;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What Main hands Log4j, from the settings. */
class MainLoggingTest {
    private static final Map<String, String> DATA_DIRECTORY = Map.of("COORDINATOR_DATA_DIRECTORY", "/data/qd");

    private static Properties configure(Map<String, String> env, String... args) {
        Properties properties = new Properties();
        Main.configureLogging(AgentConfig.read(env, args), properties);
        return properties;
    }

    @Test
    void theLogDirectoryDefaultsToTheDataDirectory() {
        Properties p = configure(DATA_DIRECTORY);
        assertEquals("/data/qd/log", p.getProperty(Main.LOG_PATH_PROPERTY));
        assertEquals("info", p.getProperty(AgentConfig.LOG_LEVEL));
        assertTrue(p.getProperty("log4j2.configurationFile").endsWith("/log4j2-dlagent.xml"),
                p.getProperty("log4j2.configurationFile"));
    }

    @Test
    void theCommandLineWins() {
        Properties p = configure(DATA_DIRECTORY, "--logging.file.path=/var/log/agent", "--dlagent.log.level=debug");
        assertEquals("/var/log/agent", p.getProperty(Main.LOG_PATH_PROPERTY));
        assertEquals("debug", p.getProperty(AgentConfig.LOG_LEVEL));
    }

    @Test
    void anExplicitSystemPropertyWins() {
        Properties properties = new Properties();
        properties.setProperty(Main.LOG_PATH_PROPERTY, "/elsewhere");
        Main.configureLogging(AgentConfig.read(DATA_DIRECTORY), properties);
        assertEquals("/elsewhere", properties.getProperty(Main.LOG_PATH_PROPERTY));
    }

    @Test
    void withoutALogDirectoryTheAgentHasNowhereToLog() {
        String problem = Main.logPathProblem(AgentConfig.read(Map.of()), new Properties());
        assertNotNull(problem);
        assertTrue(problem.contains("--logging.file.path"), problem);
        assertNull(Main.logPathProblem(AgentConfig.read(DATA_DIRECTORY), new Properties()));
        assertNull(Main.logPathProblem(AgentConfig.read(Map.of(), "--logging.file.path=/d"), new Properties()));
        Properties given = new Properties();
        given.setProperty(Main.LOG_PATH_PROPERTY, "/d");
        assertNull(Main.logPathProblem(AgentConfig.read(Map.of()), given));
    }

    /** Collects what reaches log4j. */
    private static final class Capture extends AbstractAppender {
        final List<LogEvent> events = new CopyOnWriteArrayList<>();

        Capture() {
            super("jul-bridge-capture", null, null, true, Property.EMPTY_ARRAY);
        }

        @Override
        public void append(LogEvent event) {
            events.add(event.toImmutable());
        }
    }

    /** grpc-java logs through java.util.logging; those records must reach Log4j, not JUL's console. */
    @Test
    void javaUtilLoggingReachesLog4j() {
        configure(DATA_DIRECTORY);
        LoggerContext context = (LoggerContext) LogManager.getContext(false);
        Configuration configuration = context.getConfiguration();
        Capture capture = new Capture();
        capture.start();
        configuration.addAppender(capture);
        configuration.getRootLogger().addAppender(capture, Level.ALL, null);
        Configurator.setLevel("io.grpc.test", Level.ALL);
        try {
            java.util.logging.Logger.getLogger("io.grpc.test").warning("a grpc warning for the agent's log");
            assertTrue(capture.events.stream().anyMatch(e -> "io.grpc.test".equals(e.getLoggerName())
                            && e.getLevel() == Level.WARN
                            && e.getMessage().getFormattedMessage().equals("a grpc warning for the agent's log")),
                    "the JUL record never reached log4j: " + capture.events);
            for (java.util.logging.Handler h : java.util.logging.Logger.getLogger("").getHandlers()) {
                assertFalse(h instanceof java.util.logging.ConsoleHandler, "JUL still writes to the console: " + h);
            }
        } finally {
            configuration.getRootLogger().removeAppender(capture.getName());
            capture.stop();
        }
    }
}
