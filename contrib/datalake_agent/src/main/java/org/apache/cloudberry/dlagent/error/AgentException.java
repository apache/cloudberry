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
package org.apache.cloudberry.dlagent.error;

import org.apache.cloudberry.dlagent.proto.BusinessErrorCode;

import java.util.Map;

/**
 * A failure the agent itself raises and can describe to the client.
 *
 * Its message is written by the agent, about the request, and goes back to
 * the client (scrubbed) in the ErrorDetail.  Anything else thrown during a
 * call -- a library's exception, a bug -- has a message nobody vetted, which
 * may name a host, a path or a key; such a failure reaches the client only as
 * a generic message and a correlation id, and its text stays in the log.
 *
 * The code says what kind of failure it is without naming a transport; the
 * gRPC layer (grpc/GrpcErrors) turns it into the status the call ends with.
 */
public class AgentException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    /**
     * What kind of failure this is.  The names are gRPC's canonical codes,
     * which is what the client finds in ErrorDetail.code.
     */
    public enum Code {
        INVALID_ARGUMENT,
        NOT_FOUND,
        ALREADY_EXISTS,
        FAILED_PRECONDITION,
        ABORTED,
        PERMISSION_DENIED,
        UNAUTHENTICATED,
        RESOURCE_EXHAUSTED,
        UNAVAILABLE,
        DATA_LOSS,
        UNIMPLEMENTED,
        CANCELLED,
        DEADLINE_EXCEEDED,
        INTERNAL
    }

    private final Code code;
    private final BusinessErrorCode businessCode;
    private final Map<String, String> labels;

    public AgentException(Code code, BusinessErrorCode businessCode, String message) {
        this(code, businessCode, message, Map.of(), null);
    }

    public AgentException(Code code, BusinessErrorCode businessCode, String message,
                          Map<String, String> labels, Throwable cause) {
        super(message, cause);
        this.code = code;
        this.businessCode = businessCode;
        this.labels = Map.copyOf(labels);
    }

    public static AgentException invalidArgument(String message) {
        return new AgentException(Code.INVALID_ARGUMENT,
                BusinessErrorCode.BUSINESS_ERROR_INVALID_ARGUMENT, message);
    }

    public static AgentException notFound(String message) {
        return new AgentException(Code.NOT_FOUND,
                BusinessErrorCode.BUSINESS_ERROR_NOT_FOUND, message);
    }

    /* The caller gave up; no business meaning, as GrpcErrors.businessCodeFor has it. */
    public static AgentException cancelled(String message) {
        return new AgentException(Code.CANCELLED,
                BusinessErrorCode.BUSINESS_ERROR_UNSPECIFIED, message);
    }

    public static AgentException deadlineExceeded(String message) {
        return new AgentException(Code.DEADLINE_EXCEEDED,
                BusinessErrorCode.BUSINESS_ERROR_UNSPECIFIED, message);
    }

    public Code code() {
        return code;
    }

    public BusinessErrorCode businessCode() {
        return businessCode;
    }

    public Map<String, String> labels() {
        return labels;
    }
}
