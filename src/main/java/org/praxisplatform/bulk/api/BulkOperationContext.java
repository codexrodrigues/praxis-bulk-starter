package org.praxisplatform.bulk.api;

import java.util.Objects;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;

/**
 * Immutable server-side execution context for a bulk operation invocation.
 */
public record BulkOperationContext(
        String resourceKey,
        String operationId,
        CanonicalOperationRef operationRef,
        BulkMode mode,
        ActionCollectionAtomicity atomicity,
        int maxTargets,
        String tenantScope,
        String actor,
        String correlationId
) {
    public BulkOperationContext {
        if (resourceKey == null || resourceKey.isBlank()) {
            throw new IllegalArgumentException("resourceKey must not be blank");
        }
        if (operationId == null || operationId.isBlank()) {
            throw new IllegalArgumentException("operationId must not be blank");
        }
        Objects.requireNonNull(operationRef, "operationRef is required");
        Objects.requireNonNull(mode, "mode is required");
        Objects.requireNonNull(atomicity, "atomicity is required");
        if (atomicity != ActionCollectionAtomicity.PER_ITEM && atomicity != ActionCollectionAtomicity.ATOMIC) {
            throw new IllegalArgumentException("atomicity must be PER_ITEM or ATOMIC");
        }
        if (maxTargets < 1) {
            throw new IllegalArgumentException("maxTargets must be positive");
        }
        if (tenantScope == null || tenantScope.isBlank()) {
            throw new IllegalArgumentException("tenantScope must not be blank");
        }
        if (actor == null || actor.isBlank()) {
            throw new IllegalArgumentException("actor must not be blank");
        }
        if (correlationId == null || correlationId.isBlank()) {
            correlationId = null;
        } else {
            String trimmed = correlationId.trim();
            correlationId = trimmed.length() > 128 ? trimmed.substring(0, 128) : trimmed;
        }
    }

    public BulkOperationContext(
            String resourceKey,
            String operationId,
            CanonicalOperationRef operationRef,
            BulkMode mode,
            ActionCollectionAtomicity atomicity,
            int maxTargets,
            String tenantScope,
            String actor
    ) {
        this(resourceKey, operationId, operationRef, mode, atomicity, maxTargets, tenantScope, actor, null);
    }
}
