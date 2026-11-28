package org.praxisplatform.bulk.spi;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.praxisplatform.bulk.model.StoredBulkExecution;
import org.praxisplatform.bulk.model.StoredBulkExecutionItem;
import org.praxisplatform.bulk.model.StoredBulkProposal;
import org.praxisplatform.uischema.bulk.BulkExecutionStatus;
import org.praxisplatform.uischema.bulk.BulkExecutionTotals;
import org.praxisplatform.uischema.command.ResourceCommandMessage;
import org.praxisplatform.uischema.dto.CursorPage;

/** Pluggable persistence boundary for confirmed bulk executions, idempotency, leases and receipts. */
public interface BulkExecutionStore {

    sealed interface ConfirmReservation permits ConfirmReservation.Reserved,
            ConfirmReservation.IdempotentReplay,
            ConfirmReservation.IdempotencyKeyConflict,
            ConfirmReservation.ConcurrencyLimitExceeded,
            ConfirmReservation.ProposalNotFound,
            ConfirmReservation.ProposalExpired,
            ConfirmReservation.ProposalBlocked,
            ConfirmReservation.ProposalAlreadyConsumed {

        record Reserved(StoredBulkProposal proposal, StoredBulkExecution execution)
                implements ConfirmReservation {}

        record IdempotentReplay(StoredBulkExecution existingExecution)
                implements ConfirmReservation {}

        record IdempotencyKeyConflict(UUID existingExecutionId, UUID existingProposalId)
                implements ConfirmReservation {}

        record ConcurrencyLimitExceeded(boolean globalLimit, long activeCount, int limit)
                implements ConfirmReservation {}

        record ProposalNotFound() implements ConfirmReservation {}

        record ProposalExpired(Instant expiredAt) implements ConfirmReservation {}

        record ProposalBlocked() implements ConfirmReservation {}

        record ProposalAlreadyConsumed(Instant consumedAt) implements ConfirmReservation {}
    }

    /**
     * Atomically resolves HTTP idempotency (per {@code tenantScope, actor, operationId, idempotencyKey})
     * and consumes a READY unexpired proposal into a new RUNNING execution row via database unique
     * constraints and {@code FOR UPDATE}. Active concurrency quotas are checked inside the
     * reservation transaction (best-effort under {@code READ COMMITTED} across distinct proposals)
     * without burning the proposal when quotas reject the confirmation.
     */
    ConfirmReservation reserveConfirmation(
            String tenantScope,
            String resourceKey,
            String operationId,
            UUID proposalId,
            String idempotencyKey,
            String actor,
            String correlationId,
            String ownerInstanceId,
            Instant leaseExpiresAt,
            int maxConcurrentPerTenant,
            int maxConcurrentGlobal,
            Instant now
    );

    long countActiveExecutions(String tenantScope);

    void recordItemResult(UUID executionId, StoredBulkExecutionItem item);

    void appendItemResults(UUID executionId, List<StoredBulkExecutionItem> items);

    boolean updateExecution(
            UUID executionId,
            BulkExecutionStatus status,
            BulkExecutionTotals totals,
            List<ResourceCommandMessage> diagnostics,
            Long batchJobExecutionId,
            Instant leaseExpiresAt,
            Instant updatedAt,
            Instant terminalAt
    );

    default boolean syncReconciliationTotals(
            UUID executionId,
            BulkExecutionTotals totals,
            Instant updatedAt
    ) {
        return false;
    }

    Optional<StoredBulkExecution> findExecution(String tenantScope, String resourceKey, UUID executionId);

    boolean isCancelRequested(UUID executionId);

    CursorPage<StoredBulkExecutionItem> findExecutionItems(
            String tenantScope,
            String resourceKey,
            UUID executionId,
            int size,
            Integer afterOrdinal
    );

    boolean markCancelRequested(String tenantScope, String resourceKey, UUID executionId, Instant now);

    default boolean renewLease(
            UUID executionId,
            String ownerInstanceId,
            Instant leaseExpiresAt,
            Instant updatedAt
    ) {
        return true;
    }

    int reconcileExpiredLeases(Instant leaseCutoff, Instant now, int limit);

    int purgeTerminated(Instant terminalCutoff, int limit);

    default int purgeStaleReconciliations(Instant reconciliationCutoff, int limit) {
        return 0;
    }
}
