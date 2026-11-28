package org.praxisplatform.bulk.api;

import java.time.Instant;
import java.util.UUID;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkMode;

/** Spring application event emitted when a confirmed bulk execution begins processing. */
public record BulkExecutionStartedEvent(
        UUID executionId,
        UUID proposalId,
        String tenantScope,
        String resourceKey,
        String operationId,
        BulkMode mode,
        BulkExecutionMode executionMode,
        ActionCollectionAtomicity atomicity,
        String actor,
        String correlationId,
        Instant startedAt
) {}
