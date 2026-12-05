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

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.impl.Log4jLogEvent;
import org.apache.logging.log4j.message.ParameterizedMessage;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CredentialScrubberTest {
    private static final String SECRET = "VALUE_THAT_MUST_NOT_ESCAPE";

    @Test
    void namedCredentialsAreScrubbedByPattern() {
        for (String text : List.of(
                "secret_access_key=" + SECRET, "access_key_id: " + SECRET,
                "session_token=\"" + SECRET + "\"", "client_secret=" + SECRET,
                "password: " + SECRET, "authorization: Bearer " + SECRET,
                "X-Amz-Credential=" + SECRET + "&X-Amz-Signature=" + SECRET,
                "s3://alice:" + SECRET + "@bucket/path", "krb_client_keytab=" + SECRET)) {
            String scrubbed = CredentialScrubber.scrub(text);
            assertFalse(scrubbed.contains(SECRET), text + " -> " + scrubbed);
            assertTrue(scrubbed.contains(CredentialScrubber.REDACTED), text + " -> " + scrubbed);
        }
    }

    @Test
    void proseErrorMessagesNamingCredentialOptionsAreNotMangled() {
        for (String message : List.of(
                "the user mapping has access_key_id but no secret_access_key",
                "client_id and client_secret must be given together",
                "bearer token file must have mode 0600")) {
            assertEquals(message, CredentialScrubber.scrub(message));
        }
    }

    @Test
    void exactValuesAreScrubbedHoweverTheyArePrinted() {
        // As TextFormat prints a Header: the name and the value apart.
        String text = "headers { key: \"secret_access_key\" values: \"" + SECRET + "\" }";
        assertTrue(CredentialScrubber.scrub(text).contains(SECRET), "no pattern can connect these");
        try (CredentialScrubber.RequestScope ignored = CredentialScrubber.openRequest(Set.of(SECRET))) {
            assertFalse(CredentialScrubber.scrub(text).contains(SECRET));
            try (CredentialScrubber.RequestScope nested = CredentialScrubber.openRequest(Set.of("other"))) {
                assertFalse(CredentialScrubber.scrub(text).contains(SECRET), "inner scopes keep outer secrets");
            }
        }
        assertTrue(CredentialScrubber.scrub(text).contains(SECRET), "the scope ends with the request");
    }

    @Test
    void processSecretsLastForTheProcess() {
        String token = "process-wide-token-41f1c2";
        CredentialScrubber.registerProcessSecret(token);
        assertFalse(CredentialScrubber.scrub("x-y: " + token).contains(token));
    }

    @Test
    void throwableTreeIsScrubbedButKeepsItsFrames() {
        String message = "password=" + SECRET;
        RuntimeException root = new RuntimeException(message, new IllegalStateException(message));
        root.addSuppressed(new RuntimeException(message));
        Throwable scrubbed = CredentialScrubber.scrub(root);
        String rendered = scrubbed + " " + scrubbed.getCause() + " " + scrubbed.getSuppressed()[0];
        assertFalse(rendered.contains(SECRET), rendered);
        assertTrue(rendered.contains("java.lang.IllegalStateException"), rendered);
        assertTrue(scrubbed.getStackTrace().length > 0);
    }

    @Test
    void rewritePolicyScrubsMessageAndThrowable() {
        LogEvent event = Log4jLogEvent.newBuilder()
                .setLevel(Level.DEBUG)
                .setLoggerName("test")
                .setMessage(new ParameterizedMessage("options {}", "secret_access_key=" + SECRET))
                .setThrown(new IllegalStateException("token=" + SECRET))
                .build();
        LogEvent rewritten = new CredentialScrubbingPolicy().rewrite(event);
        assertFalse(rewritten.getMessage().getFormattedMessage().contains(SECRET));
        assertFalse(rewritten.getThrown().toString().contains(SECRET));
    }
}
