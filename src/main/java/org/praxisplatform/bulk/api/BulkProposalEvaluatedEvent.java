package org.praxisplatform.bulk.api;

import java.time.Instant;
import java.util.UUID;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposalStatus;

/** Spring application event emitted after a bulk proposal evaluation is persisted. */
public record BulkProposalEvaluatedEvent(
        UUID proposalId,
        String tenantScope,
        String resourceKey,
        String operationId,
        BulkMode mode,
        BulkExecutionMode executionMode,
        ActionCollectionAtomicity atomicity,
        BulkProposalStatus status,
        long targetCount,
        String actor,
        String correlationId,
        Instant createdAt
) {}
