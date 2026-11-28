package org.praxisplatform.bulk.api;

import java.time.Instant;
import java.util.UUID;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkExecutionStatus;
import org.praxisplatform.uischema.bulk.BulkExecutionTotals;
import org.praxisplatform.uischema.bulk.BulkMode;

/** Spring application event emitted when a bulk execution reaches a terminal or reconciled state. */
public record BulkExecutionCompletedEvent(
        UUID executionId,
        UUID proposalId,
        String tenantScope,
        String resourceKey,
        String operationId,
        BulkMode mode,
        BulkExecutionMode executionMode,
        ActionCollectionAtomicity atomicity,
        BulkExecutionStatus status,
        BulkExecutionTotals totals,
        String actor,
        String correlationId,
        Instant completedAt
) {}
