package org.praxisplatform.bulk.api;

import java.util.Map;
import java.util.Objects;
import org.springframework.http.HttpStatus;

/** Typed protocol/execution exception translated to canonical HTTP error responses. */
public class BulkExecutionException extends RuntimeException {

    private final HttpStatus status;
    private final String errorCode;
    private final String target;
    private final Map<String, Object> metadata;

    public BulkExecutionException(
            HttpStatus status,
            String errorCode,
            String message,
            String target,
            Map<String, Object> metadata,
            Throwable cause
    ) {
        super(message, cause);
        this.status = Objects.requireNonNull(status, "status is required");
        this.errorCode = (errorCode == null || errorCode.isBlank()) ? "BULK_ERROR" : errorCode.trim();
        this.target = (target == null || target.isBlank()) ? null : target.trim();
        this.metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
    }

    public BulkExecutionException(HttpStatus status, String errorCode, String message) {
        this(status, errorCode, message, null, Map.of(), null);
    }

    public HttpStatus status() { return status; }
    public String errorCode() { return errorCode; }
    public String target() { return target; }
    public Map<String, Object> metadata() { return metadata; }

    public static BulkExecutionException disabled() {
        return new BulkExecutionException(
                HttpStatus.SERVICE_UNAVAILABLE, "BULK_UNAVAILABLE", "Bulk execution is disabled.");
    }

    public static BulkExecutionException unavailable(String message) {
        return new BulkExecutionException(HttpStatus.SERVICE_UNAVAILABLE, "BULK_UNAVAILABLE", message);
    }

    public static BulkExecutionException notFound(String errorCode, String message) {
        return new BulkExecutionException(HttpStatus.NOT_FOUND, errorCode, message);
    }

    public static BulkExecutionException forbidden(String message) {
        return new BulkExecutionException(HttpStatus.FORBIDDEN, "BULK_FORBIDDEN", message);
    }

    public static BulkExecutionException conflict(String errorCode, String message) {
        return new BulkExecutionException(HttpStatus.CONFLICT, errorCode, message);
    }

    public static BulkExecutionException conflict(
            String errorCode, String message, Map<String, Object> metadata) {
        return new BulkExecutionException(HttpStatus.CONFLICT, errorCode, message, null, metadata, null);
    }

    public static BulkExecutionException expired(String message) {
        return new BulkExecutionException(HttpStatus.GONE, "BULK_PROPOSAL_EXPIRED", message);
    }

    public static BulkExecutionException invalid(String errorCode, String message) {
        return new BulkExecutionException(HttpStatus.UNPROCESSABLE_ENTITY, errorCode, message);
    }

    public static BulkExecutionException badRequest(String errorCode, String message) {
        return new BulkExecutionException(HttpStatus.BAD_REQUEST, errorCode, message);
    }

    public static BulkExecutionException tooManyRequests(String message) {
        return new BulkExecutionException(HttpStatus.TOO_MANY_REQUESTS, "BULK_CONCURRENCY_LIMIT", message);
    }
}
