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

import org.apache.logging.log4j.core.Core;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.rewrite.RewritePolicy;
import org.apache.logging.log4j.core.config.plugins.Plugin;
import org.apache.logging.log4j.core.config.plugins.PluginFactory;
import org.apache.logging.log4j.core.impl.Log4jLogEvent;
import org.apache.logging.log4j.message.SimpleMessage;

/**
 * Scrubs every log event before an appender writes it.
 *
 * Scrubbing where the event is written, rather than where each message is
 * built, is what makes it cover code the agent does not own: Netty's frame
 * log, gRPC's warnings, a library's exception.  The Rewrite appender calls
 * this on the logging thread, so the request scope of
 * {@link CredentialScrubber} still applies.
 */
@Plugin(name = "CredentialScrubbingPolicy", category = Core.CATEGORY_NAME,
        elementType = "rewritePolicy", printObject = true)
public final class CredentialScrubbingPolicy implements RewritePolicy {

    @PluginFactory
    public static CredentialScrubbingPolicy createPolicy() {
        return new CredentialScrubbingPolicy();
    }

    @Override
    public LogEvent rewrite(LogEvent event) {
        String formatted = event.getMessage() == null
                ? null : event.getMessage().getFormattedMessage();
        String scrubbed = CredentialScrubber.scrub(formatted);
        Throwable thrown = event.getThrown();
        if (thrown == null && (formatted == null || formatted.equals(scrubbed))) {
            return event;
        }
        Log4jLogEvent.Builder builder = new Log4jLogEvent.Builder(event)
                .setMessage(new SimpleMessage(scrubbed == null ? "" : scrubbed));
        if (thrown != null) {
            builder.setThrown(CredentialScrubber.scrub(thrown)).setThrownProxy(null);
        }
        return builder.build();
    }
}
