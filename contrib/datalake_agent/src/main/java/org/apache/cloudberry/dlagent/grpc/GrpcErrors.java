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

import com.google.protobuf.Any;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import org.apache.cloudberry.dlagent.error.AgentException;
import org.apache.cloudberry.dlagent.proto.BusinessErrorCode;
import org.apache.cloudberry.dlagent.proto.ErrorDetail;
import org.apache.cloudberry.dlagent.security.CredentialScrubber;
import org.slf4j.Logger;

import java.util.Map;
import java.util.UUID;

/**
 * Builds the google.rpc.Status a failed call ends with: the gRPC code, a
 * message, and one ErrorDetail (proto/README.md, "Errors").
 */
public final class GrpcErrors {
    /*
     * The trailer gRPC carries a google.rpc.Status in.  Named explicitly:
     * ProtoUtils.keyForProto would name it after the message type,
     * "google.rpc.Status-bin", which no client reads.
     */
    static final Metadata.Key<com.google.rpc.Status> STATUS_DETAILS_KEY = Metadata.Key.of(
            "grpc-status-details-bin",
            io.grpc.protobuf.ProtoUtils.metadataMarshaller(com.google.rpc.Status.getDefaultInstance()));

    private GrpcErrors() {
    }

    /**
     * The business code for a failure that did not name one.  A client
     * branches on it, so it is only as specific as the gRPC code allows;
     * UNIMPLEMENTED, CANCELLED and the like have no business meaning.
     */
    public static BusinessErrorCode businessCodeFor(Status.Code code) {
        return switch (code) {
            case INVALID_ARGUMENT, OUT_OF_RANGE -> BusinessErrorCode.BUSINESS_ERROR_INVALID_ARGUMENT;
            case NOT_FOUND -> BusinessErrorCode.BUSINESS_ERROR_NOT_FOUND;
            case ALREADY_EXISTS -> BusinessErrorCode.BUSINESS_ERROR_ALREADY_EXISTS;
            case ABORTED -> BusinessErrorCode.BUSINESS_ERROR_CONFLICT;
            case UNAUTHENTICATED -> BusinessErrorCode.BUSINESS_ERROR_UNAUTHENTICATED;
            case PERMISSION_DENIED -> BusinessErrorCode.BUSINESS_ERROR_PERMISSION_DENIED;
            case RESOURCE_EXHAUSTED -> BusinessErrorCode.BUSINESS_ERROR_RESOURCE_EXHAUSTED;
            case UNAVAILABLE -> BusinessErrorCode.BUSINESS_ERROR_UNAVAILABLE;
            case INTERNAL, UNKNOWN, DATA_LOSS -> BusinessErrorCode.BUSINESS_ERROR_INTERNAL;
            default -> BusinessErrorCode.BUSINESS_ERROR_UNSPECIFIED;
        };
    }

    /**
     * Whether the same request, sent again with the same operation_id, may
     * succeed: the failure was the agent's or the network's, not the
     * request's.  A conflict is not: the same change against the same base
     * conflicts again.
     */
    public static boolean retryable(Status.Code code) {
        return switch (code) {
            case UNAVAILABLE, RESOURCE_EXHAUSTED, DEADLINE_EXCEEDED -> true;
            default -> false;
        };
    }

    /*
     * The status code an AgentException ends a call with.  The names are the
     * same; the switch has no default, so a code added to AgentException.Code
     * does not compile until it is given one here.
     */
    static Status.Code toGrpc(AgentException.Code code) {
        return switch (code) {
            case INVALID_ARGUMENT -> Status.Code.INVALID_ARGUMENT;
            case NOT_FOUND -> Status.Code.NOT_FOUND;
            case ALREADY_EXISTS -> Status.Code.ALREADY_EXISTS;
            case FAILED_PRECONDITION -> Status.Code.FAILED_PRECONDITION;
            case ABORTED -> Status.Code.ABORTED;
            case PERMISSION_DENIED -> Status.Code.PERMISSION_DENIED;
            case UNAUTHENTICATED -> Status.Code.UNAUTHENTICATED;
            case RESOURCE_EXHAUSTED -> Status.Code.RESOURCE_EXHAUSTED;
            case UNAVAILABLE -> Status.Code.UNAVAILABLE;
            case DATA_LOSS -> Status.Code.DATA_LOSS;
            case UNIMPLEMENTED -> Status.Code.UNIMPLEMENTED;
            case CANCELLED -> Status.Code.CANCELLED;
            case DEADLINE_EXCEEDED -> Status.Code.DEADLINE_EXCEEDED;
            case INTERNAL -> Status.Code.INTERNAL;
        };
    }

    /** A failure with its ErrorDetail, ready to close a call with. */
    public static StatusRuntimeException status(Status.Code code, BusinessErrorCode businessCode,
                                                String type, String message,
                                                String correlationId, Map<String, String> labels) {
        String safe = CredentialScrubber.scrub(message == null ? "" : message);
        ErrorDetail detail = ErrorDetail.newBuilder()
                .setCode(code.name())
                .setType(type)
                .setMessage(safe)
                .setCorrelationId(correlationId)
                .putAllLabels(labels)
                .setBusinessCode(businessCode)
                .setRetryable(retryable(code))
                .build();
        com.google.rpc.Status rich = com.google.rpc.Status.newBuilder()
                .setCode(code.value())
                .setMessage(safe)
                .addDetails(Any.pack(detail))
                .build();
        return StatusProto.toStatusRuntimeException(rich);
    }

    /**
     * Turns whatever a call threw into what the client may see, and logs it
     * under the correlation id.  The client gets the agent's own message for
     * an AgentException or a status agent code chose, and the log gets the
     * one line of {@link #logFailure}; anything else is unexpected, so the
     * client gets a generic message and the log the full throwable, scrubbed,
     * at ERROR.  No stack trace leaves the process.
     *
     * @param method the RPC, "cloudberry.datalake.v1.IcebergCatalogService/LoadTable"
     */
    public static StatusRuntimeException fromThrowable(Throwable error, String correlationId,
                                                       String method, Logger log) {
        if (error instanceof AgentException agent) {
            logFailure(log, correlationId, method, toGrpc(agent.code()), agent.businessCode(),
                    error.getClass().getSimpleName(), agent.getMessage(), error);
            return status(toGrpc(agent.code()), agent.businessCode(), error.getClass().getSimpleName(),
                    agent.getMessage(), correlationId, agent.labels());
        }
        if (error instanceof StatusRuntimeException grpc) {
            /*
             * Raised by agent code that chose its own status, e.g. the
             * UNIMPLEMENTED of an RPC not written yet; its description is
             * that code's own text.
             */
            Status s = grpc.getStatus();
            logFailure(log, correlationId, method, s.getCode(), businessCodeFor(s.getCode()),
                    "StatusRuntimeException", s.getDescription(), error);
            return status(s.getCode(), businessCodeFor(s.getCode()), "StatusRuntimeException",
                    s.getDescription(), correlationId, Map.of());
        }
        log.error("call failed; correlation_id={}, type={}", correlationId,
                error.getClass().getName(), error);
        return status(Status.Code.INTERNAL, BusinessErrorCode.BUSINESS_ERROR_INTERNAL,
                "InternalError", "internal error in the datalake agent (correlation_id="
                        + correlationId + ")", correlationId, Map.of());
    }

    /**
     * Logs a call that failed in a way the agent describes to its client, as
     * one line at INFO: the correlation id the client was given, the RPC, and
     * the status code, business code, type and message of its ErrorDetail.
     * Only at DEBUG does the line carry the failure's stack trace; the
     * failure is never logged twice.
     */
    static void logFailure(Logger log, String correlationId, String method, Status.Code code,
                           BusinessErrorCode businessCode, String type, String message,
                           Throwable error) {
        String line = "call failed; correlation_id={}, method={}, code={}, business_code={}, type={}, "
                + "message={}";
        if (error != null && log.isDebugEnabled()) {
            log.info(line, correlationId, method, code, businessCode, type, message, error);
        } else {
            log.info(line, correlationId, method, code, businessCode, type, message);
        }
    }

    static String newCorrelationId() {
        return UUID.randomUUID().toString();
    }
}
