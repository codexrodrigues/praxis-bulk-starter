package org.praxisplatform.bulk.engine;

import jakarta.validation.ConstraintViolationException;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import org.praxisplatform.bulk.api.BulkExecutionException;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.bulk.spi.BulkDiagnosticTranslator;
import org.praxisplatform.bulk.spi.BulkDomainExceptionTranslator;
import org.praxisplatform.rules.contract.RuleDecision;
import org.praxisplatform.rules.violation.PraxisRuleViolationException;
import org.praxisplatform.rules.violation.SlotViolationDetail;
import org.praxisplatform.uischema.bulk.BulkFieldChangeValidationException;
import org.praxisplatform.uischema.bulk.BulkItemStatus;
import org.praxisplatform.uischema.command.ResourceCommandErrorCategory;
import org.praxisplatform.uischema.command.ResourceCommandMessage;
import org.praxisplatform.uischema.concurrency.ResourceVersionPreconditionException;
import org.praxisplatform.uischema.spi.PraxisContributorComposer;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.http.HttpStatus;
import org.springframework.transaction.TransactionTimedOutException;
import org.springframework.web.client.RestClientResponseException;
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
    private static final Class<?> JPA_PESSIMISTIC_LOCK =
            loadOptionalClass("jakarta.persistence.PessimisticLockException");
    private static final Class<?> JPA_LOCK_TIMEOUT =
            loadOptionalClass("jakarta.persistence.LockTimeoutException");
    private static final Class<?> HIBERNATE_CONSTRAINT_VIOLATION =
            loadOptionalClass("org.hibernate.exception.ConstraintViolationException");
    private static final Class<?> HIBERNATE_STALE_STATE =
            loadOptionalClass("org.hibernate.StaleStateException");
    private static final Class<?> HIBERNATE_PROPERTY_VALUE =
            loadOptionalClass("org.hibernate.PropertyValueException");

    private final BulkMessageResolver messageResolver;
    private final List<BulkDomainExceptionTranslator> domainTranslators;

    /** Creates a default translator using English fallback messages and no custom domain translators. */
    public DefaultBulkDiagnosticTranslator() {
        this(BulkMessageResolver.defaults(), List.of());
    }

    /**
     * Creates a localized translator backed by {@code messageResolver} and optional ordered
     * {@link BulkDomainExceptionTranslator} contributors.
     *
     * @param messageResolver message resolver (defaults to {@link BulkMessageResolver#defaults()} when {@code null})
     * @param domainTranslators optional custom domain exception translators (ordered stably via {@link PraxisContributorComposer})
     */
    public DefaultBulkDiagnosticTranslator(
            BulkMessageResolver messageResolver,
            Collection<BulkDomainExceptionTranslator> domainTranslators
    ) {
        this.messageResolver = messageResolver == null ? BulkMessageResolver.defaults() : messageResolver;
        this.domainTranslators = PraxisContributorComposer.composeOrdered(domainTranslators);
    }

    @Override
    public TranslatedFailure translate(BulkOperationContext context, Throwable error) {
        Objects.requireNonNull(error, "error");
        for (BulkDomainExceptionTranslator translator : domainTranslators) {
            TranslatedFailure custom = translator.translate(context, error);
            if (custom != null) {
                return custom;
            }
        }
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
                            preconditionFailed
                                    ? messageResolver.resolve(
                                            "praxis.bulk.error.version.conflict",
                                            "Resource version changed before confirmation.")
                                    : messageResolver.resolve(
                                            "praxis.bulk.error.precondition.required",
                                            "A valid resource version precondition (ETag) is required for this operation."),
                            null,
                            Map.of()
                    )
            );
        }
        if (isInstance(root, OptimisticLockingFailureException.class)
                || isInstance(root, JPA_OPTIMISTIC_LOCK)
                || isInstance(root, HIBERNATE_STALE_STATE)) {
            return new TranslatedFailure(
                    BulkItemStatus.CONFLICT,
                    new ResourceCommandMessage(
                            ResourceCommandErrorCategory.PRECONDITION,
                            "BULK_VERSION_CONFLICT",
                            messageResolver.resolve(
                                    "praxis.bulk.error.version.conflict.concurrent",
                                    "Resource version changed concurrently."),
                            null,
                            Map.of()
                    )
            );
        }
        if (root instanceof DataIntegrityViolationException
                || isInstance(root, HIBERNATE_CONSTRAINT_VIOLATION)
                || isInstance(root, HIBERNATE_PROPERTY_VALUE)) {
            return new TranslatedFailure(
                    BulkItemStatus.CONFLICT,
                    new ResourceCommandMessage(
                            ResourceCommandErrorCategory.CONFLICT_DEPENDENCY,
                            "BULK_DATA_INTEGRITY_CONFLICT",
                            messageResolver.resolve(
                                    "praxis.bulk.error.data.integrity",
                                    "Operation conflicts with database integrity constraints."),
                            null,
                            Map.of()
                    )
            );
        }
        if (root instanceof PessimisticLockingFailureException
                || isInstance(root, JPA_PESSIMISTIC_LOCK)
                || isInstance(root, JPA_LOCK_TIMEOUT)) {
            return new TranslatedFailure(
                    BulkItemStatus.CONFLICT,
                    new ResourceCommandMessage(
                            ResourceCommandErrorCategory.CONFLICT_DEPENDENCY,
                            "BULK_LOCK_CONFLICT",
                            messageResolver.resolve(
                                    "praxis.bulk.error.lock.conflict",
                                    "Target resource is locked concurrently."),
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
                            messageResolver.resolve(
                                    "praxis.bulk.error.unit.deadline",
                                    "Target processing exceeded unit deadline."),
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
                            messageResolver.resolve(
                                    "praxis.bulk.error.target.unauthorized",
                                    "Target is not authorized for this operation."),
                            null,
                            Map.of()
                    )
            );
        }
        String unavailableCode = serviceUnavailableCodeOf(root);
        if (unavailableCode != null) {
            return unavailable(unavailableCode);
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
                            messageResolver.resolve(
                                    "praxis.bulk.error.target.not.found",
                                    "Target resource was not found."),
                            null,
                            Map.of()
                    )
            );
        }
        if (root instanceof ResponseStatusException statusEx) {
            return translateResponseStatus(statusEx);
        }
        if (root instanceof ConstraintViolationException cve) {
            return new TranslatedFailure(
                    BulkItemStatus.INVALID,
                    new ResourceCommandMessage(
                            ResourceCommandErrorCategory.VALIDATION,
                            "BULK_TARGET_INVALID",
                            formatConstraintViolations(cve),
                            null,
                            Map.of()
                    )
            );
        }
        if (root instanceof BulkFieldChangeValidationException fieldEx) {
            return translateFieldChangeValidation(fieldEx);
        }
        if (root instanceof IllegalArgumentException) {
            return new TranslatedFailure(
                    BulkItemStatus.INVALID,
                    new ResourceCommandMessage(
                            ResourceCommandErrorCategory.VALIDATION,
                            "BULK_TARGET_INVALID",
                            messageResolver.resolve(
                                    "praxis.bulk.error.target.invalid",
                                    "Invalid bulk target input."),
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
                        messageResolver.resolve(
                                "praxis.bulk.error.target.unexpected",
                                "Target could not be processed."),
                        null,
                        Map.of()
                )
        );
    }

    private TranslatedFailure translateFieldChangeValidation(BulkFieldChangeValidationException ex) {
        String field = ex.field();
        String code = nonBlank(ex.errorCode(), "BULK_TARGET_INVALID");
        return new TranslatedFailure(
                BulkItemStatus.INVALID,
                new ResourceCommandMessage(
                        ResourceCommandErrorCategory.VALIDATION,
                        code,
                        formatFieldValidationMessage(ex.reason(), field),
                        null,
                        Map.of()
                )
        );
    }

    private String formatFieldValidationMessage(
            BulkFieldChangeValidationException.Reason reason,
            String field
    ) {
        if (reason == null) {
            return messageResolver.resolve("praxis.bulk.error.target.invalid", "Invalid bulk target input.");
        }
        return switch (reason) {
            case EMPTY_CHANGES -> messageResolver.resolve(
                    "praxis.bulk.error.field.empty.changes",
                    "At least one bulk field change is required.");
            case NULL_CHANGE -> messageResolver.resolve(
                    "praxis.bulk.error.field.null.change",
                    "Bulk field changes must not contain null entries.");
            case DUPLICATE_FIELD -> field != null
                    ? messageResolver.resolve(
                            "praxis.bulk.error.field.duplicate.named",
                            new Object[]{field},
                            "Field '" + field + "' was provided more than once.")
                    : messageResolver.resolve(
                            "praxis.bulk.error.field.duplicate",
                            "Bulk field changes must not repeat fields.");
            case NOT_WRITABLE -> field != null
                    ? messageResolver.resolve(
                            "praxis.bulk.error.field.not.writable.named",
                            new Object[]{field},
                            "Field '" + field + "' is not writable in this bulk operation.")
                    : messageResolver.resolve(
                            "praxis.bulk.error.field.not.writable",
                            "Bulk field is not writable.");
            case NOT_CLEARABLE -> field != null
                    ? messageResolver.resolve(
                            "praxis.bulk.error.field.not.clearable.named",
                            new Object[]{field},
                            "Field '" + field + "' cannot be cleared in this bulk operation.")
                    : messageResolver.resolve(
                            "praxis.bulk.error.field.not.clearable",
                            "Bulk field cannot be cleared.");
            case INVALID_TYPE -> field != null
                    ? messageResolver.resolve(
                            "praxis.bulk.error.field.invalid.type.named",
                            new Object[]{field},
                            "Field '" + field + "' has an invalid value type.")
                    : messageResolver.resolve(
                            "praxis.bulk.error.field.invalid.type",
                            "Bulk field value has an invalid type.");
            case INVALID_VALUE -> field != null
                    ? messageResolver.resolve(
                            "praxis.bulk.error.field.invalid.value.named",
                            new Object[]{field},
                            "Field '" + field + "' has an invalid value.")
                    : messageResolver.resolve(
                            "praxis.bulk.error.field.invalid.value",
                            "Bulk field value is invalid.");
        };
    }

    private TranslatedFailure translateBulkExecutionException(BulkExecutionException ex) {
        int code = ex.status().value();
        if (code >= 500 && code != 503) {
            return new TranslatedFailure(
                    BulkItemStatus.INVALID,
                    new ResourceCommandMessage(
                            ResourceCommandErrorCategory.UNEXPECTED_SANITIZED,
                            "BULK_UNEXPECTED_ERROR",
                            messageResolver.resolve(
                                    "praxis.bulk.error.target.unexpected",
                                    "Target could not be processed."),
                            null,
                            Map.of()
                    )
            );
        }
        if (code == 403) {
            return new TranslatedFailure(
                    BulkItemStatus.DENIED,
                    new ResourceCommandMessage(
                            ResourceCommandErrorCategory.PERMISSION,
                            ex.errorCode(),
                            resolveBulkExecutionMessage(ex, messageResolver.resolve(
                                    "praxis.bulk.error.target.denied", "Target is denied.")),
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
                            resolveBulkExecutionMessage(ex, messageResolver.resolve(
                                    "praxis.bulk.error.target.not.found", "Target resource was not found.")),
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
                            resolveBulkExecutionMessage(ex, messageResolver.resolve(
                                    "praxis.bulk.error.target.conflict", "Target conflict.")),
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
                        resolveBulkExecutionMessage(ex, messageResolver.resolve(
                                "praxis.bulk.error.target.validation.failed", "Target validation failed.")),
                        null,
                        Map.of()
                )
        );
    }

    private String resolveBulkExecutionMessage(BulkExecutionException ex, String fallback) {
        String base = nonBlank(ex.getMessage(), fallback);
        if (ex.messageKey() != null) {
            return messageResolver.resolve(ex.messageKey(), ex.messageArgs(), base);
        }
        return base;
    }

    private TranslatedFailure translateRuleViolation(PraxisRuleViolationException rules) {
        boolean conflict = rules.getHttpStatus() == 409;
        BulkItemStatus status = conflict ? BulkItemStatus.CONFLICT : BulkItemStatus.INVALID;
        ResourceCommandErrorCategory category = conflict
                ? ResourceCommandErrorCategory.CONFLICT_DEPENDENCY
                : ResourceCommandErrorCategory.VALIDATION;
        String fallback = messageResolver.resolve(
                "praxis.bulk.error.rule.violation",
                "Domain rule rejected the operation.");
        if (rules.getViolations() != null && !rules.getViolations().isEmpty()) {
            var first = rules.getViolations().getFirst();
            String joinedMessages = rules.getViolations().stream()
                    .map(SlotViolationDetail::messagePtBr)
                    .filter(msg -> msg != null && !msg.isBlank())
                    .map(String::trim)
                    .distinct()
                    .limit(3)
                    .collect(Collectors.joining("; "));
            return new TranslatedFailure(
                    status,
                    new ResourceCommandMessage(
                            category,
                            nonBlank(first.code(), "BULK_RULE_VIOLATION"),
                            nonBlank(joinedMessages, fallback),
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
                        nonBlank(rules.getMessage(), fallback),
                        null,
                        Map.of()
                )
        );
    }

    private TranslatedFailure translateResponseStatus(ResponseStatusException ex) {
        int code = ex.getStatusCode().value();
        if (code >= 500 && code != 503) {
            return new TranslatedFailure(
                    BulkItemStatus.INVALID,
                    new ResourceCommandMessage(
                            ResourceCommandErrorCategory.UNEXPECTED_SANITIZED,
                            "BULK_UNEXPECTED_ERROR",
                            messageResolver.resolve(
                                    "praxis.bulk.error.target.unexpected",
                                    "Target could not be processed."),
                            null,
                            Map.of()
                    )
            );
        }
        String message = nonBlank(ex.getReason(), messageResolver.resolve(
                "praxis.bulk.error.target.rejected",
                "Target request was rejected."));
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

    private TranslatedFailure unavailable(String code) {
        return new TranslatedFailure(
                BulkItemStatus.INVALID,
                new ResourceCommandMessage(
                        ResourceCommandErrorCategory.UNAVAILABLE,
                        code,
                        messageResolver.resolve(
                                "praxis.bulk.error.service.unavailable",
                                "A service required to process this target is unavailable."),
                        null,
                        Map.of())
        );
    }

    static String serviceUnavailableCode(Throwable error) {
        return serviceUnavailableCodeOf(unwrap(error));
    }

    private static String serviceUnavailableCodeOf(Throwable cause) {
        if (cause instanceof ResponseStatusException response && response.getStatusCode().value() == 503) {
            return "BULK_UNAVAILABLE";
        }
        if (cause instanceof RestClientResponseException client && client.getStatusCode().value() == 503) {
            return "BULK_UNAVAILABLE";
        }
        if (cause instanceof BulkExecutionException bulk && bulk.status() == HttpStatus.SERVICE_UNAVAILABLE) {
            return bulk.errorCode();
        }
        return null;
    }

    private static Throwable unwrap(Throwable error) {
        Throwable original = Objects.requireNonNull(error, "error");
        Throwable current = original;
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        while (current != null && visited.add(current)) {
            if (isRecognizedCause(current)) {
                return current;
            }
            current = current.getCause();
        }
        return original;
    }

    private static boolean isRecognizedCause(Throwable ex) {
        return ex instanceof ResourceVersionPreconditionException
                || isInstance(ex, OptimisticLockingFailureException.class)
                || isInstance(ex, JPA_OPTIMISTIC_LOCK)
                || isInstance(ex, HIBERNATE_STALE_STATE)
                || ex instanceof DataIntegrityViolationException
                || isInstance(ex, HIBERNATE_CONSTRAINT_VIOLATION)
                || isInstance(ex, HIBERNATE_PROPERTY_VALUE)
                || ex instanceof PessimisticLockingFailureException
                || isInstance(ex, JPA_PESSIMISTIC_LOCK)
                || isInstance(ex, JPA_LOCK_TIMEOUT)
                || ex instanceof TransactionTimedOutException
                || ex instanceof QueryTimeoutException
                || isInstance(ex, SECURITY_ACCESS_DENIED)
                || ex instanceof BulkExecutionException
                || ex instanceof PraxisRuleViolationException
                || isInstance(ex, JPA_ENTITY_NOT_FOUND)
                || ex instanceof ResponseStatusException
                || ex instanceof RestClientResponseException
                || ex instanceof ConstraintViolationException
                || ex instanceof BulkFieldChangeValidationException;
    }

    private String formatConstraintViolations(ConstraintViolationException ex) {
        String fallback = messageResolver.resolve("praxis.bulk.error.target.invalid", "Invalid bulk target input.");
        if (ex.getConstraintViolations() == null || ex.getConstraintViolations().isEmpty()) {
            return fallback;
        }
        String joined = ex.getConstraintViolations().stream()
                .map(v -> {
                    String path = v.getPropertyPath() == null ? "" : v.getPropertyPath().toString();
                    String msg = nonBlank(v.getMessage(), "invalid value");
                    return path.isBlank() ? msg : path + ": " + msg;
                })
                .distinct()
                .sorted()
                .limit(3)
                .collect(Collectors.joining("; "));
        return joined.isBlank() ? fallback : joined;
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
