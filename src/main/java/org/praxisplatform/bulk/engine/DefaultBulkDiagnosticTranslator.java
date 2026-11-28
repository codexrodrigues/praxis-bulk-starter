package org.praxisplatform.bulk.engine;

import jakarta.validation.ConstraintViolationException;
import java.util.Map;
import java.util.Objects;
import org.praxisplatform.bulk.api.BulkExecutionException;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.bulk.spi.BulkDiagnosticTranslator;
import org.praxisplatform.rules.contract.RuleDecision;
import org.praxisplatform.rules.violation.PraxisRuleViolationException;
import org.praxisplatform.uischema.bulk.BulkItemStatus;
import org.praxisplatform.uischema.command.ResourceCommandErrorCategory;
import org.praxisplatform.uischema.command.ResourceCommandMessage;
import org.praxisplatform.uischema.concurrency.ResourceVersionPreconditionException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.http.HttpStatus;
import org.springframework.transaction.TransactionTimedOutException;
import org.springframework.web.server.ResponseStatusException;

/**
 * Default exception-to-diagnostic translator mapping concurrency, security, rules engine, and
 * validation failures to sanitized public {@link ResourceCommandMessage} entries.
 */
public class DefaultBulkDiagnosticTranslator implements BulkDiagnosticTranslator {

    private static final Class<?> SECURITY_ACCESS_DENIED =
            loadOptionalClass("org.springframework.security.access.AccessDeniedException");
    private static final Class<?> JPA_OPTIMISTIC_LOCK =
            loadOptionalClass("jakarta.persistence.OptimisticLockException");
    private static final Class<?> JPA_ENTITY_NOT_FOUND =
            loadOptionalClass("jakarta.persistence.EntityNotFoundException");

    @Override
    public TranslatedFailure translate(BulkOperationContext context, Throwable error) {
        Throwable root = unwrap(error);
        if (root instanceof ResourceVersionPreconditionException precondition) {
            boolean preconditionFailed = precondition.status() == HttpStatus.PRECONDITION_FAILED;
            return new TranslatedFailure(
                    BulkItemStatus.CONFLICT,
                    new ResourceCommandMessage(
                            preconditionFailed
                                    ? ResourceCommandErrorCategory.PRECONDITION
                                    : ResourceCommandErrorCategory.VALIDATION,
                            preconditionFailed ? "BULK_VERSION_CONFLICT" : "BULK_PRECONDITION_REQUIRED",
                            nonBlank(precondition.getMessage(), "Resource version changed before confirmation."),
                            null,
                            Map.of()
                    )
            );
        }
        if (isInstance(root, OptimisticLockingFailureException.class)
                || isInstance(root, JPA_OPTIMISTIC_LOCK)) {
            return new TranslatedFailure(
                    BulkItemStatus.CONFLICT,
                    new ResourceCommandMessage(
                            ResourceCommandErrorCategory.PRECONDITION,
                            "BULK_VERSION_CONFLICT",
                            "Resource version changed concurrently.",
                            null,
                            Map.of()
                    )
            );
        }
        if (root instanceof DataIntegrityViolationException) {
            return new TranslatedFailure(
                    BulkItemStatus.CONFLICT,
                    new ResourceCommandMessage(
                            ResourceCommandErrorCategory.CONFLICT_DEPENDENCY,
                            "BULK_DATA_INTEGRITY_CONFLICT",
                            "Operation conflicts with database integrity constraints.",
                            null,
                            Map.of()
                    )
            );
        }
        if (root instanceof TransactionTimedOutException || root instanceof QueryTimeoutException) {
            return new TranslatedFailure(
                    BulkItemStatus.INVALID,
                    new ResourceCommandMessage(
                            ResourceCommandErrorCategory.UNAVAILABLE,
                            "BULK_UNIT_DEADLINE_EXCEEDED",
                            "Target processing exceeded unit deadline.",
                            null,
                            Map.of()
                    )
            );
        }
        if (isInstance(root, SECURITY_ACCESS_DENIED)) {
            return new TranslatedFailure(
                    BulkItemStatus.DENIED,
                    new ResourceCommandMessage(
                            ResourceCommandErrorCategory.PERMISSION,
                            "BULK_TARGET_UNAVAILABLE",
                            nonBlank(root.getMessage(), "Target is not authorized for this operation."),
                            null,
                            Map.of()
                    )
            );
        }
        if (root instanceof BulkExecutionException bulkEx) {
            return translateBulkExecutionException(bulkEx);
        }
        if (root instanceof PraxisRuleViolationException rules) {
            return translateRuleViolation(rules);
        }
        if (isInstance(root, JPA_ENTITY_NOT_FOUND)) {
            return new TranslatedFailure(
                    BulkItemStatus.INVALID,
                    new ResourceCommandMessage(
                            ResourceCommandErrorCategory.NOT_FOUND,
                            "BULK_TARGET_NOT_FOUND",
                            "Target resource was not found.",
                            null,
                            Map.of()
                    )
            );
        }
        if (root instanceof ResponseStatusException statusEx) {
            return translateResponseStatus(statusEx);
        }
        if (root instanceof ConstraintViolationException || root instanceof IllegalArgumentException) {
            return new TranslatedFailure(
                    BulkItemStatus.INVALID,
                    new ResourceCommandMessage(
                            ResourceCommandErrorCategory.VALIDATION,
                            "BULK_TARGET_INVALID",
                            nonBlank(root.getMessage(), "Invalid bulk target input."),
                            null,
                            Map.of()
                    )
            );
        }
        return new TranslatedFailure(
                BulkItemStatus.INVALID,
                new ResourceCommandMessage(
                        ResourceCommandErrorCategory.UNEXPECTED_SANITIZED,
                        "BULK_TARGET_INVALID",
                        "Target could not be processed.",
                        null,
                        Map.of()
                )
        );
    }

    private TranslatedFailure translateBulkExecutionException(BulkExecutionException ex) {
        int code = ex.status().value();
        if (code == 403) {
            return new TranslatedFailure(
                    BulkItemStatus.DENIED,
                    new ResourceCommandMessage(
                            ResourceCommandErrorCategory.PERMISSION,
                            ex.errorCode(),
                            nonBlank(ex.getMessage(), "Target is denied."),
                            null,
                            Map.of()
                    )
            );
        }
        if (code == 404) {
            return new TranslatedFailure(
                    BulkItemStatus.INVALID,
                    new ResourceCommandMessage(
                            ResourceCommandErrorCategory.NOT_FOUND,
                            ex.errorCode(),
                            nonBlank(ex.getMessage(), "Target not found."),
                            null,
                            Map.of()
                    )
            );
        }
        if (code == 409 || code == 412) {
            return new TranslatedFailure(
                    BulkItemStatus.CONFLICT,
                    new ResourceCommandMessage(
                            code == 412
                                    ? ResourceCommandErrorCategory.PRECONDITION
                                    : ResourceCommandErrorCategory.CONFLICT_DEPENDENCY,
                            ex.errorCode(),
                            nonBlank(ex.getMessage(), "Target conflict."),
                            null,
                            Map.of()
                    )
            );
        }
        return new TranslatedFailure(
                BulkItemStatus.INVALID,
                new ResourceCommandMessage(
                        ResourceCommandErrorCategory.VALIDATION,
                        ex.errorCode(),
                        nonBlank(ex.getMessage(), "Target validation failed."),
                        null,
                        Map.of()
                )
        );
    }

    private TranslatedFailure translateRuleViolation(PraxisRuleViolationException rules) {
        boolean conflict = rules.getHttpStatus() == 409;
        BulkItemStatus status = conflict ? BulkItemStatus.CONFLICT : BulkItemStatus.INVALID;
        ResourceCommandErrorCategory category = conflict
                ? ResourceCommandErrorCategory.CONFLICT_DEPENDENCY
                : ResourceCommandErrorCategory.VALIDATION;
        if (rules.getViolations() != null && !rules.getViolations().isEmpty()) {
            var first = rules.getViolations().getFirst();
            return new TranslatedFailure(
                    status,
                    new ResourceCommandMessage(
                            category,
                            nonBlank(first.code(), "BULK_RULE_VIOLATION"),
                            nonBlank(first.messagePtBr(), "Domain rule rejected the operation."),
                            null,
                            Map.of()
                    )
            );
        }
        String code = rules.getDecision() == RuleDecision.DENY ? "BULK_RULE_VIOLATION" : "BULK_TARGET_INVALID";
        return new TranslatedFailure(
                status,
                new ResourceCommandMessage(
                        category,
                        code,
                        nonBlank(rules.getMessage(), "Domain rule rejected the operation."),
                        null,
                        Map.of()
                )
        );
    }

    private TranslatedFailure translateResponseStatus(ResponseStatusException ex) {
        int code = ex.getStatusCode().value();
        String message = nonBlank(ex.getReason(), "Target request was rejected.");
        if (code == 403) {
            return new TranslatedFailure(
                    BulkItemStatus.DENIED,
                    new ResourceCommandMessage(ResourceCommandErrorCategory.PERMISSION, "BULK_TARGET_UNAVAILABLE", message, null, Map.of())
            );
        }
        if (code == 404) {
            return new TranslatedFailure(
                    BulkItemStatus.INVALID,
                    new ResourceCommandMessage(ResourceCommandErrorCategory.NOT_FOUND, "BULK_TARGET_NOT_FOUND", message, null, Map.of())
            );
        }
        if (code == 412) {
            return new TranslatedFailure(
                    BulkItemStatus.CONFLICT,
                    new ResourceCommandMessage(ResourceCommandErrorCategory.PRECONDITION, "BULK_VERSION_CONFLICT", message, null, Map.of())
            );
        }
        if (code == 409) {
            return new TranslatedFailure(
                    BulkItemStatus.CONFLICT,
                    new ResourceCommandMessage(ResourceCommandErrorCategory.CONFLICT_DEPENDENCY, "BULK_STATE_CONFLICT", message, null, Map.of())
            );
        }
        return new TranslatedFailure(
                BulkItemStatus.INVALID,
                new ResourceCommandMessage(ResourceCommandErrorCategory.VALIDATION, "BULK_TARGET_INVALID", message, null, Map.of())
        );
    }

    private static Throwable unwrap(Throwable error) {
        Throwable current = Objects.requireNonNull(error, "error");
        while (current.getCause() != null && current.getCause() != current) {
            if (current instanceof ResourceVersionPreconditionException
                    || current instanceof PraxisRuleViolationException
                    || current instanceof BulkExecutionException
                    || current instanceof ResponseStatusException
                    || current instanceof ConstraintViolationException
                    || current instanceof DataIntegrityViolationException
                    || current instanceof TransactionTimedOutException
                    || current instanceof QueryTimeoutException
                    || isInstance(current, SECURITY_ACCESS_DENIED)
                    || isInstance(current, OptimisticLockingFailureException.class)
                    || isInstance(current, JPA_OPTIMISTIC_LOCK)
                    || isInstance(current, JPA_ENTITY_NOT_FOUND)) {
                return current;
            }
            current = current.getCause();
        }
        return current;
    }

    private static boolean isInstance(Throwable ex, Class<?> type) {
        return type != null && ex != null && type.isInstance(ex);
    }

    private static Class<?> loadOptionalClass(String name) {
        try {
            return Class.forName(name, false, DefaultBulkDiagnosticTranslator.class.getClassLoader());
        } catch (ClassNotFoundException | LinkageError missing) {
            return null;
        }
    }

    private static String nonBlank(String candidate, String fallback) {
        return candidate == null || candidate.isBlank() ? fallback : candidate.trim();
    }
}
