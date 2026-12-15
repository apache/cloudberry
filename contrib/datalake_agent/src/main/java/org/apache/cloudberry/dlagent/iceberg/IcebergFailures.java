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
package org.apache.cloudberry.dlagent.iceberg;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.cloudberry.dlagent.error.AgentException;
import org.apache.cloudberry.dlagent.error.AgentException.Code;
import org.apache.cloudberry.dlagent.proto.BusinessErrorCode;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.exceptions.ValidationException;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.io.UncheckedIOException;
import java.util.Map;

/**
 * What an Iceberg or storage failure means to the client.
 *
 * The client branches on the business code (proto/README.md, "Errors"), so
 * the failures it can act on are given one here: a missing metadata or table
 * file is NOT_FOUND, a conflicting concurrent change is CONFLICT, bad input
 * is INVALID_ARGUMENT, storage that refuses the request's credentials is
 * PERMISSION_DENIED, and transient storage errors (5xx/429/408/network) are
 * UNAVAILABLE, which the client may retry.  Anything else stays what it was
 * and reaches the client as an internal error with a correlation id.
 *
 * The messages are written here, about the request, and name only what the
 * request named; the library's own text, which may hold a host or a signed
 * URL, stays in the server log.  Iceberg's validation messages are the
 * exception: they describe the table (a column, a conflicting file) and are
 * what a user needs to see, and they are scrubbed on the way out like any
 * other.
 */
final class IcebergFailures {
    private IcebergFailures() {
    }

    static RuntimeException translate(RuntimeException error, String location) {
        if (error instanceof AgentException) {
            return error;
        }
        if (error instanceof NotFoundException || error instanceof NoSuchTableException
                || cause(error, NoSuchKeyException.class) != null) {
            String msg = error.getMessage();
            String description = (msg != null && !msg.contains(location) && !(error instanceof NoSuchTableException))
                    ? "a table file referenced by " + location + " was not found"
                    : "there is no table metadata at " + location;
            return new AgentException(Code.NOT_FOUND, BusinessErrorCode.BUSINESS_ERROR_NOT_FOUND,
                    description, Map.of(), error);
        }
        if (error instanceof AlreadyExistsException) {
            return new AgentException(Code.ALREADY_EXISTS,
                    BusinessErrorCode.BUSINESS_ERROR_ALREADY_EXISTS,
                    "a table already exists at " + location, Map.of(), error);
        }
        if (error instanceof CommitFailedException) {
            return conflict(error.getMessage(), error);
        }
        if (error instanceof ValidationException) {
            String msg = error.getMessage();
            if (isInputValidation(msg)) {
                return AgentException.invalidArgument(msg);
            }
            return conflict(msg, error);
        }
        S3Exception s3 = cause(error, S3Exception.class);
        if (s3 != null) {
            int code = s3.statusCode();
            if (code == 403 || code == 401 || isS3AuthError(s3)) {
                return new AgentException(Code.PERMISSION_DENIED,
                        BusinessErrorCode.BUSINESS_ERROR_PERMISSION_DENIED,
                        "storage refused access to " + location + " (HTTP " + code + ")",
                        Map.of(), error);
            }
            if (code == 404) {
                return new AgentException(Code.NOT_FOUND,
                        BusinessErrorCode.BUSINESS_ERROR_NOT_FOUND,
                        "storage has no bucket or object at " + location, Map.of(), error);
            }
            if (code == 408 || code == 429 || code >= 500 || isS3RetryableError(s3)) {
                return unavailable("storage answered HTTP " + code + " for " + location, error);
            }
            if (code == 400) {
                return new AgentException(Code.INVALID_ARGUMENT,
                        BusinessErrorCode.BUSINESS_ERROR_INVALID_ARGUMENT,
                        "storage rejected the request for " + location + " (HTTP 400)",
                        Map.of(), error);
            }
            return new AgentException(Code.FAILED_PRECONDITION,
                    BusinessErrorCode.BUSINESS_ERROR_UNSPECIFIED,
                    "storage answered HTTP " + code + " for " + location, Map.of(), error);
        }
        if (cause(error, SdkClientException.class) != null) {
            return unavailable("cannot reach the storage holding " + location, error);
        }
        if (error instanceof RuntimeIOException || error instanceof UncheckedIOException) {
            if (cause(error, JsonProcessingException.class) != null) {
                return new AgentException(Code.DATA_LOSS,
                        BusinessErrorCode.BUSINESS_ERROR_UNSPECIFIED,
                        "table metadata at " + location + " is not valid JSON", Map.of(), error);
            }
            return unavailable("cannot read or write " + location, error);
        }
        return error;
    }

    private static boolean isInputValidation(String msg) {
        if (msg == null) {
            return false;
        }
        return msg.startsWith("Invalid S3 URI")
                || msg.startsWith("Invalid value for conversion")
                || msg.startsWith("Cannot find field")
                || msg.startsWith("Cannot bind")
                || msg.startsWith("Cannot parse");
    }

    private static boolean isS3AuthError(S3Exception s3) {
        AwsErrorDetails details = s3.awsErrorDetails();
        if (details == null || details.errorCode() == null) {
            return false;
        }
        return switch (details.errorCode()) {
            case "ExpiredToken", "ExpiredTokenException", "InvalidAccessKeyId",
                    "SignatureDoesNotMatch", "AccessDenied", "InvalidToken" -> true;
            default -> false;
        };
    }

    /**
     * S3 reports transient timeouts (e.g. RequestTimeout) and some throttling
     * codes with HTTP 400 rather than 408/429/503; keep them retryable.
     */
    private static boolean isS3RetryableError(S3Exception s3) {
        if (s3.isThrottlingException()) {
            return true;
        }
        AwsErrorDetails details = s3.awsErrorDetails();
        if (details == null || details.errorCode() == null) {
            return false;
        }
        return switch (details.errorCode()) {
            case "RequestTimeout", "SlowDown", "ServiceUnavailable", "InternalError",
                    "RequestLimitExceeded", "Throttling", "ThrottlingException",
                    "PriorRequestNotComplete", "TransactionInProgress" -> true;
            default -> false;
        };
    }

    static AgentException conflict(String message, Throwable cause) {
        return new AgentException(Code.ABORTED, BusinessErrorCode.BUSINESS_ERROR_CONFLICT,
                message, Map.of(), cause);
    }

    /*
     * A table that is no longer the one the client loaded.  The client's view
     * is stale rather than its request malformed, so the business code is
     * CONFLICT, on FAILED_PRECONDITION: retrying the same request cannot help.
     */
    static AgentException uuidMismatch(String location) {
        return new AgentException(Code.FAILED_PRECONDITION,
                BusinessErrorCode.BUSINESS_ERROR_CONFLICT,
                "the table at " + location + " is not the one expected_table_uuid names;"
                        + " it was dropped and recreated, or the wrong version was given");
    }

    private static AgentException unavailable(String message, Throwable cause) {
        return new AgentException(Code.UNAVAILABLE, BusinessErrorCode.BUSINESS_ERROR_UNAVAILABLE,
                message, Map.of(), cause);
    }

    private static <T extends Throwable> T cause(Throwable error, Class<T> type) {
        for (Throwable t = error; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (type.isInstance(t)) {
                return type.cast(t);
            }
        }
        return null;
    }
}
