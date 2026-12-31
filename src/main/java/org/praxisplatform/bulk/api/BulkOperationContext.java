package org.praxisplatform.bulk.api;

import java.util.Objects;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.bulk.BulkApprovalPolicy;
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
        String correlationId,
        BulkApprovalPolicy approvalPolicy
) {
    public BulkOperationContext {
        if (resourceKey == null || resourceKey.isBlank()) {
            throw new IllegalArgumentException("resourceKey must not be blank");
        }
        if (resourceKey.length() > 160) {
            throw new IllegalArgumentException("resourceKey must not exceed 160 characters");
        }
        if (operationId == null || operationId.isBlank()) {
            throw new IllegalArgumentException("operationId must not be blank");
        }
        if (operationId.length() > 200) {
            throw new IllegalArgumentException("operationId must not exceed 200 characters");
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
        if (tenantScope.length() > 128) {
            throw new IllegalArgumentException("tenantScope must not exceed 128 characters");
        }
        if (actor == null || actor.isBlank()) {
            throw new IllegalArgumentException("actor must not be blank");
        }
        actor = actor.trim();
        if (actor.length() > 160) {
            throw new IllegalArgumentException("actor must not exceed 160 characters");
        }
        if (correlationId == null || correlationId.isBlank()) {
            correlationId = null;
        } else {
            String trimmed = correlationId.trim();
            correlationId = trimmed.length() > 128 ? trimmed.substring(0, 128) : trimmed;
        }
        if (approvalPolicy == null) {
            approvalPolicy = BulkApprovalPolicy.SINGLE_OWNER;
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
            String actor,
            String correlationId
    ) {
        this(
                resourceKey,
                operationId,
                operationRef,
                mode,
                atomicity,
                maxTargets,
                tenantScope,
                actor,
                correlationId,
                BulkApprovalPolicy.SINGLE_OWNER
        );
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
        this(
                resourceKey,
                operationId,
                operationRef,
                mode,
                atomicity,
                maxTargets,
                tenantScope,
                actor,
                null,
                BulkApprovalPolicy.SINGLE_OWNER
        );
    }
}
