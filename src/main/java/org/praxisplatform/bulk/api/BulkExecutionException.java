package org.praxisplatform.bulk.api;

import java.util.Map;
import java.util.Objects;
import org.jspecify.annotations.Nullable;
import org.springframework.http.HttpStatus;

/** Typed protocol/execution exception translated to canonical HTTP error responses. */
public class BulkExecutionException extends RuntimeException {

    private static final Object[] EMPTY_ARGS = new Object[0];

    private final HttpStatus status;
    private final String errorCode;
    private final String target;
    private final Map<String, Object> metadata;
    private final @Nullable String messageKey;
    private final Object[] messageArgs;

    public BulkExecutionException(
            HttpStatus status,
            String errorCode,
            String message,
            String target,
            Map<String, Object> metadata,
            Throwable cause
    ) {
        this(status, errorCode, message, target, metadata, cause, null, EMPTY_ARGS);
    }

    public BulkExecutionException(
            HttpStatus status,
            String errorCode,
            String message,
            String target,
            Map<String, Object> metadata,
            Throwable cause,
            @Nullable String messageKey,
            @Nullable Object[] messageArgs
    ) {
        super(message, cause);
        this.status = Objects.requireNonNull(status, "status is required");
        this.errorCode = (errorCode == null || errorCode.isBlank()) ? "BULK_ERROR" : errorCode.trim();
        this.target = (target == null || target.isBlank()) ? null : target.trim();
        this.metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
        this.messageKey = (messageKey == null || messageKey.isBlank()) ? null : messageKey.trim();
        this.messageArgs = (messageArgs == null || messageArgs.length == 0) ? EMPTY_ARGS : messageArgs.clone();
    }

    public BulkExecutionException(HttpStatus status, String errorCode, String message) {
        this(status, errorCode, message, null, Map.of(), null, null, EMPTY_ARGS);
    }

    public HttpStatus status() { return status; }
    public String errorCode() { return errorCode; }
    public String target() { return target; }
    public Map<String, Object> metadata() { return metadata; }
    public @Nullable String messageKey() { return messageKey; }
    public Object[] messageArgs() { return messageArgs.length == 0 ? EMPTY_ARGS : messageArgs.clone(); }

    /**
     * Returns an immutable copy carrying an explicit i18n message key and optional arguments,
     * preserving the existing fallback message, status, code, target, metadata, and cause.
     */
    public BulkExecutionException withMessageKey(@Nullable String messageKey, Object... messageArgs) {
        return new BulkExecutionException(
                status, errorCode, getMessage(), target, metadata, getCause(), messageKey, messageArgs);
    }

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
