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
package org.apache.cloudberry.dlagent.config;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The agent's settings, flat {@code key=value}, from three places:
 *
 * <ol>
 * <li><b>Precedence</b>: command line ({@code --key=value}) &gt; environment
 *     &gt; the packaged application.properties.
 * <li><b>Relaxed binding</b>: case and the separators {@code . - _} do not
 *     distinguish keys, so {@code dlagent.grpc.port} and
 *     {@code DLAGENT_GRPC_PORT} name one setting.  That is how an environment
 *     variable is recognised as a setting at all.
 * <li><b>Placeholders</b>: {@code ${name}} or {@code ${name:default}},
 *     resolved against the merged settings and then the environment.  The
 *     text after the colon is a literal, not another name to look up.  A
 *     placeholder that resolves to nothing stays in the value as written, so
 *     the caller can tell that it did not resolve.  A value may refer to
 *     settings that refer to others, to any depth; a chain that comes back to
 *     a name it is already resolving is an error that names the chain.
 * </ol>
 *
 * <p>The rules follow Spring Boot's externalized configuration, so that the
 * agent's settings are given and overridden the way most Java services take
 * theirs.  This class implements them; the agent does not depend on Spring.
 */
public final class DlConfig {

    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{([^:}]+)(?::([^}]*))?}");

    /** Raw values, by normalised key. */
    private final Map<String, String> values;
    private final Map<String, String> environment;
    /** The normalised keys of the properties file. */
    private final Set<String> declared;

    private DlConfig(Map<String, String> values, Map<String, String> environment, Set<String> declared) {
        this.values = values;
        this.environment = environment;
        this.declared = declared;
    }

    /**
     * Builds the effective settings.
     *
     * @param propertiesFile the packaged application.properties, may be null
     * @param environment    the process environment
     * @param args           command line arguments; those of the form
     *                       {@code --key=value} (or {@code --key}, meaning
     *                       true) are settings, the rest are ignored
     */
    public static DlConfig load(InputStream propertiesFile, Map<String, String> environment,
                                String[] args) throws IOException {
        Map<String, String> values = new LinkedHashMap<>();

        // Lowest precedence first, so later puts win.
        Set<String> declared = new HashSet<>();
        if (propertiesFile != null) {
            Properties p = new Properties();
            p.load(propertiesFile);
            rejectCollisions(p);
            for (String name : p.stringPropertyNames()) {
                values.put(normalise(name), p.getProperty(name));
            }
            declared.addAll(values.keySet());
        }
        for (Map.Entry<String, String> e : environment.entrySet()) {
            // Only environment entries that name a setting of the file can
            // win over it; otherwise PATH or HOME would shadow a setting with
            // the same normalised name.
            if (values.containsKey(normalise(e.getKey()))) {
                values.put(normalise(e.getKey()), e.getValue());
            }
        }
        for (String arg : args) {
            if (arg.startsWith("--")) {
                String body = arg.substring(2);
                int eq = body.indexOf('=');
                String key = eq < 0 ? body : body.substring(0, eq);
                String value = eq < 0 ? "true" : body.substring(eq + 1);
                values.put(normalise(key), value);
            }
        }
        return new DlConfig(values, environment, Set.copyOf(declared));
    }

    /** Whether the properties file names this setting, under relaxed binding. */
    public boolean declares(String key) {
        return declared.contains(normalise(key));
    }

    /**
     * Fails if two properties in the FILE collapse to the same normalised key.
     *
     * <p>Only the file is checked: an environment variable or a command-line
     * argument matching an existing key is an override, which is the whole
     * point, whereas two different keys in one file becoming one is a silent
     * loss of a setting.
     */
    private static void rejectCollisions(Properties file) {
        Map<String, String> seen = new LinkedHashMap<>();
        for (String name : file.stringPropertyNames()) {
            String previous = seen.put(normalise(name), name);
            if (previous != null && !previous.equals(name)) {
                throw new IllegalStateException(
                        "configuration keys '" + previous + "' and '" + name
                                + "' are indistinguishable under relaxed binding; one of "
                                + "them would be silently ignored");
            }
        }
    }

    /**
     * Lower-cased, with {@code - _ .} dropped rather than mapped onto each
     * other: the environment form uses {@code _} for both {@code .} and
     * {@code -}, so no one-to-one substitution makes the spellings agree.
     * That folds {@code a.bc} and {@code ab.c} together, which is why
     * {@link #load} refuses such a pair in the file.
     */
    static String normalise(String key) {
        StringBuilder sb = new StringBuilder(key.length());
        for (int i = 0; i < key.length(); i++) {
            char c = key.charAt(i);
            if (c == '-' || c == '_' || c == '.') {
                continue;
            }
            sb.append(Character.toLowerCase(c));
        }
        return sb.toString();
    }

    public String get(String key, String defaultValue) {
        String raw = values.get(normalise(key));
        return raw == null ? defaultValue : resolve(raw, List.of());
    }

    public String get(String key) {
        return get(key, null);
    }

    /** Only true or false, in any case: Boolean.parseBoolean would take "yes" for false. */
    public boolean getBoolean(String key, boolean defaultValue) {
        String v = get(key);
        if (v == null) {
            return defaultValue;
        }
        String value = v.trim();
        if (value.equalsIgnoreCase("true") || value.equalsIgnoreCase("false")) {
            return Boolean.parseBoolean(value);
        }
        throw new IllegalArgumentException(key + " must be true or false, not \"" + v + "\"");
    }

    public int getInt(String key, int defaultValue) {
        String v = get(key);
        return v == null || v.trim().isEmpty() ? defaultValue : Integer.parseInt(v.trim());
    }

    /**
     * @param resolving the names whose values are being resolved, outermost
     *                  first.  A name that would be looked up while it is
     *                  still being resolved can only lead back to itself, so
     *                  it ends resolution instead of a fixed depth limit: any
     *                  chain without a cycle resolves, however long.
     */
    private String resolve(String raw, List<String> resolving) {
        Matcher m = PLACEHOLDER.matcher(raw);
        StringBuilder sb = new StringBuilder();
        while (m.find()) {
            String name = m.group(1);
            String fallback = m.group(2);
            if (resolving.contains(name)) {
                StringBuilder chain = new StringBuilder();
                for (String n : resolving.subList(resolving.indexOf(name), resolving.size())) {
                    chain.append("${").append(n).append("} -> ");
                }
                throw new IllegalStateException("placeholder cycle: " + chain + "${" + name + "}");
            }
            String v = values.get(normalise(name));
            if (v == null) {
                v = environment.get(name);
            }
            if (v == null) {
                v = fallback == null ? m.group(0) : fallback;
            } else {
                List<String> deeper = new ArrayList<>(resolving);
                deeper.add(name);
                v = resolve(v, deeper);
            }
            m.appendReplacement(sb, Matcher.quoteReplacement(v));
        }
        m.appendTail(sb);
        return sb.toString();
    }
}
