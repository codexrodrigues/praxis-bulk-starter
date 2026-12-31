package org.praxisplatform.bulk.model;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkExecutionStatus;
import org.praxisplatform.uischema.bulk.BulkExecutionTotals;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.command.ResourceCommandMessage;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;

/** Stored bulk execution record with idempotency, lease and Spring Batch correlation fields. */
public record StoredBulkExecution(
        UUID executionId,
        UUID proposalId,
        String tenantScope,
        String resourceKey,
        String operationId,
        CanonicalOperationRef operationRef,
        String idempotencyKey,
        BulkMode mode,
        BulkExecutionMode executionMode,
        ActionCollectionAtomicity atomicity,
        BulkExecutionStatus status,
        String actor,
        String correlationId,
        String ownerInstanceId,
        Instant leaseExpiresAt,
        Long batchJobExecutionId,
        BulkExecutionTotals totals,
        List<ResourceCommandMessage> diagnostics,
        Instant createdAt,
        Instant updatedAt,
        Instant terminalAt,
        String proposalActor
) {
    public StoredBulkExecution(
            UUID executionId,
            UUID proposalId,
            String tenantScope,
            String resourceKey,
            String operationId,
            CanonicalOperationRef operationRef,
            String idempotencyKey,
            BulkMode mode,
            BulkExecutionMode executionMode,
            ActionCollectionAtomicity atomicity,
            BulkExecutionStatus status,
            String actor,
            String correlationId,
            String ownerInstanceId,
            Instant leaseExpiresAt,
            Long batchJobExecutionId,
            BulkExecutionTotals totals,
            List<ResourceCommandMessage> diagnostics,
            Instant createdAt,
            Instant updatedAt,
            Instant terminalAt
    ) {
        this(
                executionId,
                proposalId,
                tenantScope,
                resourceKey,
                operationId,
                operationRef,
                idempotencyKey,
                mode,
                executionMode,
                atomicity,
                status,
                actor,
                correlationId,
                ownerInstanceId,
                leaseExpiresAt,
                batchJobExecutionId,
                totals,
                diagnostics,
                createdAt,
                updatedAt,
                terminalAt,
                actor
        );
    }

    public String effectiveProposalActor() {
        return (proposalActor == null || proposalActor.isBlank()) ? actor : proposalActor;
    }

    public BulkExecution toPublicExecution() {
        return new BulkExecution(
                executionId.toString(),
                proposalId.toString(),
                operationRef,
                mode,
                executionMode,
                atomicity,
                status,
                createdAt,
                updatedAt,
                terminalAt,
                totals,
                diagnostics
        );
    }
}
