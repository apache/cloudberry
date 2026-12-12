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
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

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

    private static String problemWith(Path logPath, String... more) {
        List<String> args = new ArrayList<>(List.of("--logging.file.path=" + logPath));
        args.addAll(List.of(more));
        return Main.logPathProblem(AgentConfig.read(Map.of(), args.toArray(new String[0])), new Properties());
    }

    private static Path todaysFile(Path directory) {
        return Main.todaysLogFile(directory);
    }

    /* What the shipped configuration's %d{yyyy-MM-dd} gives; ISO dates would differ under a Thai locale. */
    @Test
    void theDaysFileIsNamedAsLog4jNamesIt() {
        Locale before = Locale.getDefault();
        try {
            Locale.setDefault(Locale.forLanguageTag("th-TH"));
            String name = Main.todaysLogFile(Path.of("/d")).getFileName().toString();
            String log4j = "dlagent-" + org.apache.logging.log4j.core.util.datetime.FastDateFormat
                    .getInstance("yyyy-MM-dd").format(new java.util.Date()) + ".log";
            assertEquals(log4j, name);
        } finally {
            Locale.setDefault(before);
        }
    }

    @Test
    void withoutALogDirectoryTheAgentHasNowhereToLog(@TempDir Path tmp) {
        String problem = Main.logPathProblem(AgentConfig.read(Map.of()), new Properties());
        assertNotNull(problem);
        assertTrue(problem.contains("--logging.file.path"), problem);
        Properties empty = new Properties();
        empty.setProperty(Main.LOG_PATH_PROPERTY, "");
        assertEquals("no log directory: the system property LOG_PATH is empty",
                Main.logPathProblem(AgentConfig.read(Map.of()), empty));
    }

    /* A missing directory is created, and the day's file is opened there, whichever way it is named. */
    @Test
    void theDaysLogFileIsOpenedFirst(@TempDir Path tmp) {
        assertNull(Main.logPathProblem(AgentConfig.read(Map.of("COORDINATOR_DATA_DIRECTORY", tmp.toString())),
                new Properties()));
        assertTrue(Files.isRegularFile(todaysFile(tmp.resolve("log"))));
        assertNull(problemWith(tmp.resolve("a/b")));
        assertTrue(Files.isRegularFile(todaysFile(tmp.resolve("a/b"))));
        Properties given = new Properties();
        given.setProperty(Main.LOG_PATH_PROPERTY, tmp.resolve("e").toString());
        assertNull(Main.logPathProblem(AgentConfig.read(Map.of()), given));
        assertTrue(Files.isRegularFile(todaysFile(tmp.resolve("e"))));
    }

    @Test
    void aSymbolicLinkToADirectoryIsADirectory(@TempDir Path tmp) throws Exception {
        Path target = Files.createDirectory(tmp.resolve("target"));
        Path link = Files.createSymbolicLink(tmp.resolve("link"), target);
        assertNull(problemWith(link));
        assertTrue(Files.isRegularFile(todaysFile(target)));
    }

    @Test
    void aRegularFileIsNotADirectory(@TempDir Path tmp) throws Exception {
        Path file = Files.createFile(tmp.resolve("file"));
        assertEquals("the log directory " + file + " is not a directory", problemWith(file));
        Properties given = new Properties();
        given.setProperty(Main.LOG_PATH_PROPERTY, file.toString());
        assertEquals("the log directory " + file + " is not a directory",
                Main.logPathProblem(AgentConfig.read(Map.of()), given));
        String underAFile = problemWith(file.resolve("log"));
        assertTrue(underAFile != null && underAFile.startsWith("cannot write a log file in " + file.resolve("log")),
                underAFile);
    }

    /* The directory is fine, the day's file is not; holds even for root. */
    @Test
    void aDaysFileThatCannotBeOpenedIsAProblem(@TempDir Path tmp) throws Exception {
        Files.createDirectory(todaysFile(tmp));
        String problem = problemWith(tmp);
        assertTrue(problem != null && problem.startsWith("cannot write a log file in " + tmp)
                && problem.endsWith("is not a regular file"), problem);
    }

    /* Opening a FIFO for writing would wait for a reader; it is refused without being opened. */
    @Test
    void aDaysFileThatIsAFifoIsAProblem(@TempDir Path tmp) throws Exception {
        Process mkfifo = new ProcessBuilder("mkfifo", todaysFile(tmp).toString()).start();
        assumeTrue(mkfifo.waitFor() == 0, "mkfifo is available");
        String problem = problemWith(tmp);
        assertTrue(problem != null && problem.endsWith(todaysFile(tmp) + " is not a regular file"), problem);
    }

    @Test
    void aDirectoryWithoutWritePermissionIsAProblem(@TempDir Path tmp) throws Exception {
        Path readOnly = Files.createDirectory(tmp.resolve("read-only"));
        Files.setPosixFilePermissions(readOnly, PosixFilePermissions.fromString("r-x------"));
        // Whoever ignores permissions, root, writes there all the same.
        assumeFalse(Files.isWritable(readOnly), "the test runs as a user permissions do not bind");
        assertEquals("cannot write a log file in " + readOnly + ": the directory needs write and search permission",
                problemWith(readOnly));
    }

    /* Today's file can be written, but tomorrow's could not be created. */
    @Test
    void aWritableDaysFileInAReadOnlyDirectoryIsAProblem(@TempDir Path tmp) throws Exception {
        Path readOnly = Files.createDirectory(tmp.resolve("read-only"));
        Files.createFile(todaysFile(readOnly));
        Files.setPosixFilePermissions(readOnly, PosixFilePermissions.fromString("r-x------"));
        try {
            assumeFalse(Files.isWritable(readOnly), "the test runs as a user permissions do not bind");
            assertEquals("cannot write a log file in " + readOnly
                    + ": the directory needs write and search permission", problemWith(readOnly));
        } finally {
            Files.setPosixFilePermissions(readOnly, PosixFilePermissions.fromString("rwx------"));
        }
    }

    @Test
    void aDirectoryWithoutSearchPermissionIsAProblem(@TempDir Path tmp) throws Exception {
        Path noSearch = Files.createDirectory(tmp.resolve("no-search"));
        Files.setPosixFilePermissions(noSearch, PosixFilePermissions.fromString("rw-------"));
        try {
            assumeFalse(Files.isExecutable(noSearch), "the test runs as a user permissions do not bind");
            String problem = problemWith(noSearch);
            assertTrue(problem != null && problem.startsWith("cannot write a log file in " + noSearch), problem);
        } finally {
            Files.setPosixFilePermissions(noSearch, PosixFilePermissions.fromString("rwx------"));
        }
    }

    /* A configuration of one's own decides where it writes, perhaps nowhere near LOG_PATH. */
    @Test
    void aConfigurationOfItsOwnIsNotChecked(@TempDir Path tmp) throws Exception {
        Path file = Files.createFile(tmp.resolve("file"));
        assertNull(problemWith(file, "--logging.config=" + tmp.resolve("console.xml")));
        Properties given = new Properties();
        given.setProperty("log4j2.configurationFile", tmp.resolve("console.xml").toString());
        assertNull(Main.logPathProblem(AgentConfig.read(Map.of(), "--logging.file.path=" + file), given));
    }

    /* The shipped configuration is checked however it is named. */
    @Test
    void theShippedConfigurationIsCheckedUnderAnyName(@TempDir Path tmp) throws Exception {
        Path file = Files.createFile(tmp.resolve("file"));
        String expected = "the log directory " + file + " is not a directory";
        assertEquals(expected, problemWith(file, "--logging.config=classpath:log4j2-dlagent.xml"));
        assertEquals(expected, problemWith(file, "--logging.config=classpath:/log4j2-dlagent.xml"));
        for (String name : List.of("classpath:log4j2-dlagent.xml",
                Main.class.getResource("/log4j2-dlagent.xml").toString())) {
            Properties given = new Properties();
            given.setProperty("log4j2.configurationFile", name);
            assertEquals(expected,
                    Main.logPathProblem(AgentConfig.read(Map.of(), "--logging.file.path=" + file), given), name);
        }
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
