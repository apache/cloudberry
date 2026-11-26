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
import org.apache.iceberg.io.BulkDeletionFailureException;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.AbortedException;
import software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.AccessDeniedException;
import java.util.Map;

/**
 * What an Iceberg or storage failure means to the client.
 *
 * The client branches on the business code (proto/README.md, "Errors"), so
 * the failures it can act on are given one here: a missing metadata or table
 * file is NOT_FOUND, a conflicting concurrent change is CONFLICT, bad input
 * is INVALID_ARGUMENT, storage that refuses the request's credentials -- or
 * a request for which no credentials could be loaded at all, or a local file
 * the agent's user may not touch -- is PERMISSION_DENIED, and transient
 * storage errors (5xx/429/408/409, the network, timeouts) are UNAVAILABLE,
 * which the client may retry.  A manifest or manifest list that Avro cannot
 * decode -- not an Avro file, or one cut short -- is DATA_LOSS: it reads the
 * same way every time, and a retry cannot help.  Anything else stays what it
 * was and reaches the client as an internal error with a correlation id.
 *
 * A ValidationException is INVALID_ARGUMENT here.  The ones that report a
 * conflicting concurrent change are thrown by a commit's validation, and the
 * stage that runs that commit turns them into CONFLICT itself, where it
 * knows that is what they are.
 *
 * The messages are written here, about the request, and name only what the
 * request named, without the user information, query or fragment of a
 * location, which may carry a secret (Locations.redact); the library's own
 * text, which may hold a host or a signed URL, stays in the server log.
 * Iceberg's validation messages are the exception: they describe the table
 * (a column, a conflicting file) and are what a user needs to see, and they
 * are scrubbed on the way out like any other.
 */
final class IcebergFailures {
    private static final String AVRO_PACKAGE = "org.apache.avro.";
    /* What Iceberg's AvroIterable says when it cannot open a file, followed by the file. */
    private static final String AVRO_OPEN_FAILED = "Failed to open file: ";

    private IcebergFailures() {
    }

    static RuntimeException translate(RuntimeException error, String location) {
        if (error instanceof AgentException) {
            return error;
        }
        String shown = Locations.redact(location);
        if (error instanceof NotFoundException || error instanceof NoSuchTableException
                || cause(error, NoSuchKeyException.class) != null) {
            /*
             * Which file is missing is known where it was read: the request's
             * own version is read by IcebergTables.readMetadata, which says
             * which location it was.  Any other is a file the version
             * references.
             */
            MissingMetadata missing = cause(error, MissingMetadata.class);
            boolean theVersion = error instanceof NoSuchTableException
                    || missing != null && sameLocation(missing.location(), location);
            String description = theVersion
                    ? "there is no table metadata at " + shown
                    : "a table file referenced by " + shown + " was not found";
            return new AgentException(Code.NOT_FOUND, BusinessErrorCode.BUSINESS_ERROR_NOT_FOUND,
                    description, Map.of(), error);
        }
        if (error instanceof AlreadyExistsException) {
            return new AgentException(Code.ALREADY_EXISTS,
                    BusinessErrorCode.BUSINESS_ERROR_ALREADY_EXISTS,
                    "a table already exists at " + shown, Map.of(), error);
        }
        if (error instanceof CommitFailedException) {
            return conflict(error.getMessage(), error);
        }
        if (error instanceof ValidationException) {
            return new AgentException(Code.INVALID_ARGUMENT,
                    BusinessErrorCode.BUSINESS_ERROR_INVALID_ARGUMENT, error.getMessage(), Map.of(), error);
        }
        if (cause(error, AccessDeniedException.class) != null) {
            return new AgentException(Code.PERMISSION_DENIED,
                    BusinessErrorCode.BUSINESS_ERROR_PERMISSION_DENIED,
                    "the file system refused the agent access to " + shown, Map.of(), error);
        }
        S3Exception s3 = cause(error, S3Exception.class);
        if (s3 != null) {
            int code = s3.statusCode();
            if (code == 403 || code == 401 || isS3AuthError(s3)) {
                return new AgentException(Code.PERMISSION_DENIED,
                        BusinessErrorCode.BUSINESS_ERROR_PERMISSION_DENIED,
                        "storage refused access to " + shown + " (HTTP " + code + ")",
                        Map.of(), error);
            }
            if (code == 404) {
                return new AgentException(Code.NOT_FOUND,
                        BusinessErrorCode.BUSINESS_ERROR_NOT_FOUND,
                        "storage has no bucket or object at " + shown, Map.of(), error);
            }
            /*
             * 409: a conditional write that met another one still in
             * progress on the same key (ConditionalRequestConflict), or an
             * operation aborted by a concurrent one (OperationAborted).
             * Neither says the key is taken -- only 412 does -- and either
             * may go through when sent again.
             */
            if (code == 408 || code == 409 || code == 429 || code >= 500 || isS3RetryableError(s3)) {
                return unavailable("storage answered HTTP " + code + " for " + shown, error);
            }
            if (code == 400) {
                return new AgentException(Code.INVALID_ARGUMENT,
                        BusinessErrorCode.BUSINESS_ERROR_INVALID_ARGUMENT,
                        "storage rejected the request for " + shown + " (HTTP 400)",
                        Map.of(), error);
            }
            return new AgentException(Code.FAILED_PRECONDITION,
                    BusinessErrorCode.BUSINESS_ERROR_UNSPECIFIED,
                    "storage answered HTTP " + code + " for " + shown, Map.of(), error);
        }
        SdkClientException client = cause(error, SdkClientException.class);
        if (client != null) {
            if (isTransient(client)) {
                return unavailable("cannot reach the storage holding " + shown, error);
            }
            /*
             * A client failure that is not the network's is the request's
             * configuration: most often no credentials -- none in the
             * request, and none the agent's host provides through the
             * default chain -- or a client that cannot be built from what
             * was sent.  The same request fails the same way again.
             */
            return new AgentException(Code.PERMISSION_DENIED,
                    BusinessErrorCode.BUSINESS_ERROR_PERMISSION_DENIED,
                    "the agent could not load credentials, or set up a client, for the storage"
                            + " holding " + shown, Map.of(), error);
        }
        if (isAvroDecodingFailure(error)) {
            String file = avroFile(error);
            String what = file != null
                    ? "the file " + Locations.redact(file) + " of the table at " + shown
                    : "a manifest or manifest list of the table at " + shown;
            return new AgentException(Code.DATA_LOSS, BusinessErrorCode.BUSINESS_ERROR_UNSPECIFIED,
                    what + " is not a readable Avro file: it is corrupt or cut short", Map.of(), error);
        }
        if (error instanceof BulkDeletionFailureException bulk) {
            return unavailable(bulk.numberFailedObjects() + " files of the table at " + shown
                    + " could not be deleted", error);
        }
        if (error instanceof RuntimeIOException || error instanceof UncheckedIOException) {
            if (cause(error, JsonProcessingException.class) != null) {
                return new AgentException(Code.DATA_LOSS,
                        BusinessErrorCode.BUSINESS_ERROR_UNSPECIFIED,
                        "table metadata at " + shown + " is not valid JSON", Map.of(), error);
            }
            return unavailable("cannot read or write " + shown, error);
        }
        return error;
    }

    /* Whether a read failed for a file that is not there, as Iceberg's FileIOs and S3 report one. */
    static boolean isNotFound(Throwable error) {
        return cause(error, NotFoundException.class) != null || cause(error, NoSuchKeyException.class) != null;
    }

    private static boolean sameLocation(String a, String b) {
        try {
            return Locations.canonical(a).equals(Locations.canonical(b));
        } catch (AgentException unusable) {
            return a.equals(b);
        }
    }

    /**
     * The metadata file a request reads, not there: the location is kept so
     * that NOT_FOUND can tell the version the request named from another
     * file.
     */
    static final class MissingMetadata extends NotFoundException {
        private static final long serialVersionUID = 1L;
        private final String location;

        MissingMetadata(String location, Throwable cause) {
            super(cause, "there is no metadata file at %s", Locations.redact(location));
            this.location = location;
        }

        String location() {
            return location;
        }
    }

    /*
     * Whether Avro could not decode a file: the deepest cause is Avro's own
     * exception (a file that is not Avro, InvalidAvroMagicException; a block
     * that does not decode), or was thrown by Avro's own code (an
     * EOFException from its decoder, for a file that ends inside its header;
     * "Invalid sync!").  An I/O failure underneath -- the network, refused
     * access -- is thrown by the stream Avro reads, not by Avro, and stays
     * what it was.
     */
    private static boolean isAvroDecodingFailure(Throwable error) {
        Throwable root = error;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        if (root.getClass().getName().startsWith(AVRO_PACKAGE)) {
            return true;
        }
        StackTraceElement[] where = root.getStackTrace();
        return where.length > 0 && where[0].getClassName().startsWith(AVRO_PACKAGE);
    }

    /*
     * The file Avro could not decode, when Iceberg named it: it does when the
     * file's header does not decode.  A failure further in names no file.
     */
    private static String avroFile(Throwable error) {
        for (Throwable t = error; t != null; t = t.getCause() == t ? null : t.getCause()) {
            String message = t.getMessage();
            if (t instanceof RuntimeIOException && message != null && message.startsWith(AVRO_OPEN_FAILED)
                    && message.length() > AVRO_OPEN_FAILED.length()) {
                return message.substring(AVRO_OPEN_FAILED.length());
            }
        }
        return null;
    }

    /*
     * A change Iceberg refuses for what the table is: position deletes in a
     * format-version 1 table, say.  The same change is refused again, so it
     * is not retryable; Iceberg's reason describes the table, as a
     * validation message does.
     */
    static AgentException refusedByTheTable(String location, IllegalArgumentException refused) {
        return new AgentException(Code.FAILED_PRECONDITION, BusinessErrorCode.BUSINESS_ERROR_UNSPECIFIED,
                "the table at " + Locations.redact(location) + " cannot take this change: "
                        + refused.getMessage(), Map.of(), refused);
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
                    "PriorRequestNotComplete", "TransactionInProgress",
                    "ConditionalRequestConflict", "OperationAborted" -> true;
            default -> false;
        };
    }

    /*
     * A client failure the network or a timeout caused, or one the SDK
     * itself calls retryable: an I/O error under it (refused or reset
     * connections, unknown hosts, TLS), a call or attempt that timed out, or
     * a call interrupted.
     */
    private static boolean isTransient(SdkClientException client) {
        if (client.retryable()) {
            return true;
        }
        for (Throwable t = client; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof IOException || t instanceof ApiCallTimeoutException
                    || t instanceof ApiCallAttemptTimeoutException || t instanceof AbortedException) {
                return true;
            }
        }
        return false;
    }

    /*
     * A bulk delete that left files behind, described by the caller, who
     * knows what was being deleted and what is left.  Refused access is the
     * agent's configuration and stays refused; anything else may succeed
     * when sent again.
     */
    static AgentException incompleteDelete(BulkDeletionFailureException failure, String message) {
        if (cause(failure, AccessDeniedException.class) != null) {
            return new AgentException(Code.PERMISSION_DENIED,
                    BusinessErrorCode.BUSINESS_ERROR_PERMISSION_DENIED,
                    message + "; the file system refused the agent access", Map.of(), failure);
        }
        return unavailable(message, failure);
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
                "the table at " + Locations.redact(location) + " is not the one expected_table_uuid"
                        + " names; it was dropped and recreated, or the wrong version was given");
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
