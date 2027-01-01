package org.praxisplatform.bulk.web;

import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.jspecify.annotations.Nullable;
import org.praxisplatform.bulk.api.BulkExecutionException;
import org.praxisplatform.bulk.engine.BulkMessageResolver;
import org.praxisplatform.uischema.rest.exceptionhandler.ErrorCategory;
import org.praxisplatform.uischema.rest.response.CustomProblemDetail;
import org.praxisplatform.uischema.rest.response.RestApiResponse;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.ServletWebRequest;
import org.springframework.web.context.request.WebRequest;

/**
 * Maps {@link BulkExecutionException} into canonical {@link RestApiResponse} + {@link CustomProblemDetail}
 * envelopes matching {@code GlobalExceptionHandler}.
 */
@RestControllerAdvice
@Order(Ordered.HIGHEST_PRECEDENCE + 20)
public class BulkExceptionHandler {

    private static final String PROBLEM_TYPE_BASE = "https://praxisplatform.org/probs/bulk/";
    private static final Set<String> RESERVED_PROBLEM_KEYS = Set.of(
            "type", "title", "status", "detail", "instance", "code", "target", "category", "correlationId");

    private static final Map<String, String> PROTOCOL_MESSAGE_KEYS = Map.ofEntries(
            Map.entry("BULK_UNAVAILABLE", "praxis.bulk.protocol.unavailable"),
            Map.entry("BULK_FORBIDDEN", "praxis.bulk.protocol.forbidden"),
            Map.entry("BULK_PROPOSAL_NOT_FOUND", "praxis.bulk.protocol.proposal.not.found"),
            Map.entry("BULK_EXECUTION_NOT_FOUND", "praxis.bulk.protocol.execution.not.found"),
            Map.entry("BULK_PROPOSAL_BLOCKED", "praxis.bulk.protocol.proposal.blocked"),
            Map.entry("BULK_PROPOSAL_EXPIRED", "praxis.bulk.protocol.proposal.expired"),
            Map.entry("BULK_PROPOSAL_CONSUMED", "praxis.bulk.protocol.proposal.consumed"),
            Map.entry("BULK_PROPOSAL_CONTRACT_MISMATCH", "praxis.bulk.protocol.proposal.contract.mismatch"),
            Map.entry("BULK_IDEMPOTENCY_KEY_REQUIRED", "praxis.bulk.protocol.idempotency.key.required"),
            Map.entry("BULK_IDEMPOTENCY_KEY_INVALID", "praxis.bulk.protocol.idempotency.key.invalid"),
            Map.entry("BULK_IDEMPOTENCY_KEY_CONFLICT", "praxis.bulk.protocol.idempotency.key.conflict"),
            Map.entry("BULK_CONCURRENCY_LIMIT", "praxis.bulk.protocol.concurrency.limit"),
            Map.entry("BULK_LEASE_LOST", "praxis.bulk.execution.lease.lost"),
            Map.entry("BULK_INVALID_UUID", "praxis.bulk.protocol.invalid.uuid"),
            Map.entry("BULK_INVALID_PAGE_SIZE", "praxis.bulk.protocol.invalid.page.size"),
            Map.entry("BULK_INVALID_CURSOR", "praxis.bulk.protocol.invalid.cursor"),
            Map.entry("BULK_REQUEST_TOO_LARGE", "praxis.bulk.protocol.request.too.large"),
            Map.entry("BULK_MODE_MISMATCH", "praxis.bulk.protocol.mode.mismatch"),
            Map.entry("BULK_TARGET_INVALID", "praxis.bulk.protocol.target.invalid"),
            Map.entry("BULK_TARGET_LIMIT_EXCEEDED", "praxis.bulk.protocol.target.limit.exceeded"),
            Map.entry("BULK_TARGET_DUPLICATE", "praxis.bulk.protocol.target.duplicate"),
            Map.entry("BULK_VERSION_INVALID", "praxis.bulk.protocol.version.invalid"),
            Map.entry("BULK_EXECUTION_MODE_UNSUPPORTED", "praxis.bulk.protocol.execution.mode.unsupported"),
            Map.entry("BULK_SELECTION_MODE_UNSUPPORTED", "praxis.bulk.protocol.selection.mode.unsupported"),
            Map.entry("BULK_FILTER_INVALID", "praxis.bulk.protocol.filter.invalid"),
            Map.entry("BULK_PARAMETERS_INVALID", "praxis.bulk.protocol.parameters.invalid"),
            Map.entry("BULK_FIELD_NOT_EDITABLE", "praxis.bulk.protocol.field.not.editable"),
            Map.entry("BULK_FIELD_NOT_CLEARABLE", "praxis.bulk.protocol.field.not.clearable"),
            Map.entry("BULK_TENANT_SCOPE_INVALID", "praxis.bulk.protocol.tenant.scope.invalid"),
            Map.entry("BULK_UNEXPECTED_ERROR", "praxis.bulk.protocol.unexpected"),
            Map.entry("BULK_SELECTION_TIMEOUT", "praxis.bulk.protocol.selection.timeout"),
            Map.entry("BULK_SELECTION_FAILED", "praxis.bulk.protocol.selection.failed"),
            Map.entry("BULK_PAYLOAD_INVALID", "praxis.bulk.protocol.payload.invalid"),
            Map.entry("BULK_ERROR", "praxis.bulk.protocol.error")
    );

    private final BulkMessageResolver messageResolver;

    public BulkExceptionHandler() {
        this(BulkMessageResolver.defaults());
    }

    public BulkExceptionHandler(@Nullable BulkMessageResolver messageResolver) {
        this.messageResolver = messageResolver == null ? BulkMessageResolver.defaults() : messageResolver;
    }

    @ExceptionHandler(BulkExecutionException.class)
    public ResponseEntity<RestApiResponse<Object>> handleBulkExecutionException(
            BulkExecutionException ex,
            WebRequest request
    ) {
        HttpStatus status = ex.status();
        boolean unexpected5xx = status.is5xxServerError() && status != HttpStatus.SERVICE_UNAVAILABLE;
        boolean serviceUnavailable503 = status == HttpStatus.SERVICE_UNAVAILABLE;
        boolean sanitize5xx = unexpected5xx || serviceUnavailable503;
        String effectiveCode = unexpected5xx ? "BULK_UNEXPECTED_ERROR" : ex.errorCode();
        String effectiveTarget = sanitize5xx ? null : ex.target();
        String message = unexpected5xx
                ? messageResolver.resolve(
                        "praxis.bulk.protocol.unexpected",
                        "Unexpected error while processing bulk request.")
                : (serviceUnavailable503
                        ? messageResolver.resolve(
                                "praxis.bulk.protocol.unavailable",
                                "Bulk execution service is unavailable.")
                        : resolveMessage(ex, effectiveCode, status));

        CustomProblemDetail problem = new CustomProblemDetail(message);
        problem.setDetail(message);
        problem.setStatus(status);
        problem.setTitle(status.getReasonPhrase());
        problem.setType(URI.create(PROBLEM_TYPE_BASE + sanitizeErrorCodeForUri(effectiveCode)));
        problem.setCode(effectiveCode);
        problem.setTarget(effectiveTarget);
        problem.setCategory(mapCategory(status));
        if (!sanitize5xx) {
            ex.metadata().forEach((key, value) -> {
                if (key != null && !RESERVED_PROBLEM_KEYS.contains(key)) {
                    problem.setProperty(key, value);
                }
            });
        }

        String correlationId = null;
        if (request instanceof ServletWebRequest servletRequest) {
            HttpServletRequest http = servletRequest.getRequest();
            String requestUri = http.getRequestURI();
            if (requestUri != null && !requestUri.isBlank()) {
                try {
                    problem.setInstance(URI.create(requestUri));
                } catch (IllegalArgumentException ignored) {
                    // Omit malformed request URI from problem detail instance.
                }
            }
            correlationId = sanitizeCorrelationId(http.getHeader("X-Correlation-ID"));
            if (correlationId != null) {
                problem.setProperty("correlationId", correlationId);
            }
        }

        ResponseEntity.BodyBuilder builder = ResponseEntity.status(status);
        if (correlationId != null) {
            builder = builder.header("X-Correlation-ID", correlationId);
        }
        return builder.body(RestApiResponse.failure(message, List.of(problem)));
    }

    private String resolveMessage(BulkExecutionException ex, String errorCode, HttpStatus status) {
        String rawMessage = ex.getMessage();
        String fallback = (rawMessage == null || rawMessage.isBlank())
                ? status.getReasonPhrase()
                : rawMessage;
        if (ex.messageKey() != null) {
            return messageResolver.resolve(ex.messageKey(), ex.messageArgs(), fallback);
        }
        if (rawMessage == null || rawMessage.isBlank()) {
            String messageKey = PROTOCOL_MESSAGE_KEYS.get(errorCode);
            if (messageKey != null) {
                return messageResolver.resolve(messageKey, status.getReasonPhrase());
            }
            return status.getReasonPhrase();
        }
        return rawMessage;
    }

    private static String sanitizeCorrelationId(String header) {
        if (header == null || header.isBlank()) {
            return null;
        }
        StringBuilder filtered = new StringBuilder(Math.min(header.length(), 128));
        for (int i = 0; i < header.length(); i++) {
            char c = header.charAt(i);
            if (!Character.isISOControl(c)) {
                filtered.append(c);
            }
        }
        String trimmed = filtered.toString().trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        return trimmed.length() > 128 ? trimmed.substring(0, 128) : trimmed;
    }

    private static String sanitizeErrorCodeForUri(String errorCode) {
        if (errorCode == null || errorCode.isBlank()) {
            return "bulk_error";
        }
        String sanitized = errorCode.trim()
                .toLowerCase(Locale.ROOT)
                .replaceAll("[^a-z0-9._-]+", "-")
                .replaceAll("^-+|-+$", "");
        return sanitized.isEmpty() ? "bulk_error" : sanitized;
    }

    private static ErrorCategory mapCategory(HttpStatus status) {
        int code = status.value();
        if (code == 401 || code == 403) {
            return ErrorCategory.SECURITY;
        }
        if (code == 409 || code == 410 || code == 412) {
            return ErrorCategory.CONFLICT;
        }
        if (code == 400 || code == 404 || code == 422) {
            return ErrorCategory.VALIDATION;
        }
        if (code >= 500 || code == 429) {
            return ErrorCategory.SYSTEM;
        }
        return ErrorCategory.BUSINESS_LOGIC;
    }
}
