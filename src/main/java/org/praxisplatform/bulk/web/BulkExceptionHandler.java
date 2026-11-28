package org.praxisplatform.bulk.web;

import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import java.util.List;
import org.praxisplatform.bulk.api.BulkExecutionException;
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

    @ExceptionHandler(BulkExecutionException.class)
    public ResponseEntity<RestApiResponse<Object>> handleBulkExecutionException(
            BulkExecutionException ex,
            WebRequest request
    ) {
        HttpStatus status = ex.status();
        String message = (ex.getMessage() == null || ex.getMessage().isBlank())
                ? status.getReasonPhrase()
                : ex.getMessage();

        CustomProblemDetail problem = new CustomProblemDetail(message);
        problem.setDetail(message);
        problem.setStatus(status);
        problem.setTitle(status.getReasonPhrase());
        problem.setType(URI.create("https://praxisplatform.org/probs/bulk/" + ex.errorCode().toLowerCase()));
        problem.setCode(ex.errorCode());
        problem.setTarget(ex.target());
        problem.setCategory(mapCategory(status));
        ex.metadata().forEach(problem::setProperty);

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
