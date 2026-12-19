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
package org.apache.cloudberry.dlagent.security;

import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Comparator;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.regex.Pattern;

/**
 * Removes credentials from text bound for a log or an error message.
 *
 * Two mechanisms, because neither is enough alone.  Exact values are the
 * reliable one: a secret the agent has seen -- a bearer token it loaded, a key
 * it found in a request's options -- is replaced wherever it appears, however
 * the text around it is shaped.  Process secrets last for the life of the
 * process; request secrets for the duration of a request scope on the current
 * thread.  The patterns are the fallback for text the agent did not build,
 * such as a library's exception message: "secret_access_key=...", a URI with
 * user info, an Authorization header.
 */
public final class CredentialScrubber {
    public static final String REDACTED = "[REDACTED]";

    private static final Set<String> PROCESS_SECRETS = new CopyOnWriteArraySet<>();
    private static final ThreadLocal<Deque<Set<String>>> REQUEST_SECRETS = new ThreadLocal<>();

    private static final Pattern URI_USERINFO = Pattern.compile(
            "(?i)\\b([a-z][a-z0-9+.-]*://)([^\\s/@]+(?::[^\\s/@]*)?@)");
    private static final Pattern NAMED_CREDENTIAL = Pattern.compile(
            "(?i)((?<![A-Za-z0-9])(?:AWSAccessKeyId|X-Amz-(?:Credential|Signature|Security-Token)|Signature|"
                    + "access[-_. ]?key(?:[-_. ]?id)?|secret(?:[-_. ]?(?:access[-_. ]?)?key)?|"
                    + "password|client[-_. ]?(?:id|secret)|credential(?:[-_. ]?chain)?|"
                    + "krb[-_. ]?(?:client[-_. ]?)?(?:principal|keytab)|"
                    + "kerberos[-_. ]?(?:principal|keytab)|"
                    + "sse[-_. ]?(?:key|kms[-_. ]?key[-_. ]?id)|"
                    + "token|access[-_. ]?token|session[-_. ]?token)\\b"
                    + "\\s*\\\"?\\s*[=:]\\s*\\\"?)([^\\s&,;\\\"]+)");
    private static final Pattern BEARER = Pattern.compile(
            "(?i)(\\bBearer\\s+)(?!token\\b)[A-Za-z0-9._~+/=-]+");

    private CredentialScrubber() {
    }

    /** A secret redacted from every log line for the rest of the process. */
    public static void registerProcessSecret(String value) {
        if (value != null && !value.isEmpty()) {
            PROCESS_SECRETS.add(value);
        }
    }

    /**
     * Opens a scope in which the given values are redacted on this thread.
     * Scopes nest, and an inner scope keeps the outer one's secrets.
     */
    public static RequestScope openRequest(Collection<String> secrets) {
        Deque<Set<String>> scopes = REQUEST_SECRETS.get();
        if (scopes == null) {
            scopes = new ArrayDeque<>();
            REQUEST_SECRETS.set(scopes);
        }
        Set<String> values = scopes.isEmpty()
                ? new LinkedHashSet<>() : new LinkedHashSet<>(scopes.peek());
        for (String secret : secrets) {
            if (secret != null && !secret.isEmpty()) {
                values.add(secret);
            }
        }
        scopes.push(values);
        return new RequestScope(scopes);
    }

    public static String scrub(String value) {
        if (value == null || value.isEmpty()) {
            return value;
        }
        Deque<Set<String>> scopes = REQUEST_SECRETS.get();
        Set<String> request = scopes == null || scopes.isEmpty() ? Set.of() : scopes.peek();
        List<String> exact = new java.util.ArrayList<>(PROCESS_SECRETS);
        exact.addAll(request);
        return scrub(value, exact);
    }

    static String scrub(String value, Collection<String> exactSecrets) {
        if (value == null || value.isEmpty()) {
            return value;
        }
        String scrubbed = value;
        // Longest first, so a secret that contains another cannot leave a piece behind.
        for (String secret : exactSecrets.stream()
                .filter(item -> item != null && !item.isEmpty())
                .sorted(Comparator.comparingInt(String::length).reversed())
                .toList()) {
            scrubbed = scrubbed.replace(secret, REDACTED);
        }
        scrubbed = URI_USERINFO.matcher(scrubbed).replaceAll("$1" + REDACTED + "@");
        scrubbed = NAMED_CREDENTIAL.matcher(scrubbed).replaceAll("$1" + REDACTED);
        return BEARER.matcher(scrubbed).replaceAll("$1" + REDACTED);
    }

    /**
     * A copy of the throwable whose messages, and those of its causes and
     * suppressed exceptions, are scrubbed.  The stack frames are kept: they
     * are what the log needs, and they hold no data.
     */
    public static Throwable scrub(Throwable error) {
        return scrub(error, new IdentityHashMap<>());
    }

    private static Throwable scrub(Throwable error, Map<Throwable, Throwable> seen) {
        if (error == null) {
            return null;
        }
        Throwable existing = seen.get(error);
        if (existing != null) {
            return existing;
        }
        String message = error.getMessage();
        SanitizedThrowable result = new SanitizedThrowable(message == null
                ? error.getClass().getName()
                : error.getClass().getName() + ": " + scrub(message));
        seen.put(error, result);
        result.setStackTrace(error.getStackTrace());
        Throwable cause = error.getCause();
        if (cause != null && cause != error) {
            result.initCause(scrub(cause, seen));
        }
        for (Throwable suppressed : error.getSuppressed()) {
            if (suppressed != error) {
                result.addSuppressed(scrub(suppressed, seen));
            }
        }
        return result;
    }

    /** Stands in for a throwable whose message has been scrubbed; names the original class. */
    static final class SanitizedThrowable extends RuntimeException {
        private static final long serialVersionUID = 1L;

        private SanitizedThrowable(String message) {
            /*
             * The one-argument constructor leaves the cause unset, so the
             * initCause() that rebuilds the chain afterwards is allowed.
             */
            super(message);
        }

        @Override
        public String toString() {
            // The message already starts with the original class name.
            return getMessage();
        }
    }

    public static final class RequestScope implements AutoCloseable {
        private final Deque<Set<String>> scopes;
        private boolean closed;

        private RequestScope(Deque<Set<String>> scopes) {
            this.scopes = scopes;
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            scopes.pop();
            if (scopes.isEmpty()) {
                REQUEST_SECRETS.remove();
            }
        }
    }
}
