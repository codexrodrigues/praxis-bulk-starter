package org.praxisplatform.bulk.store.memory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.praxisplatform.bulk.engine.BulkMessageResolver;
import org.praxisplatform.bulk.engine.KeysetCursorCodec;
import org.praxisplatform.bulk.model.StoredBulkExecution;
import org.praxisplatform.bulk.model.StoredBulkExecutionItem;
import org.praxisplatform.bulk.model.StoredBulkProposal;
import org.praxisplatform.bulk.model.StoredBulkProposalItem;
import org.praxisplatform.bulk.spi.BulkExecutionStore;
import org.praxisplatform.bulk.spi.BulkProposalStore;
import org.praxisplatform.uischema.bulk.BulkExecutionStatus;
import org.praxisplatform.uischema.bulk.BulkExecutionTotals;
import org.praxisplatform.uischema.bulk.BulkItemStatus;
import org.praxisplatform.uischema.bulk.BulkProposalItemResult;
import org.praxisplatform.uischema.bulk.BulkProposalStatus;
import org.praxisplatform.uischema.command.ResourceCommandErrorCategory;
import org.praxisplatform.uischema.command.ResourceCommandMessage;
import org.praxisplatform.uischema.dto.CursorPage;

/**
 * Thread-safe in-memory implementation of {@link BulkProposalStore} and {@link BulkExecutionStore}
 * for fast unit testing, quickstarts, and single-node development environments.
 */
public class InMemoryBulkStore implements BulkProposalStore, BulkExecutionStore {

    private record IdempotencyKey(String tenantScope, String actor, String operationId, String key) {}

    private final Map<UUID, StoredBulkProposal> proposals = new ConcurrentHashMap<>();
    private final Map<UUID, List<StoredBulkProposalItem>> proposalItems = new ConcurrentHashMap<>();
    private final Map<UUID, StoredBulkExecution> executions = new ConcurrentHashMap<>();
    private final Map<UUID, List<StoredBulkExecutionItem>> executionItems = new ConcurrentHashMap<>();
    private final Map<IdempotencyKey, UUID> executionByIdempotency = new ConcurrentHashMap<>();
    private final Object lock = new Object();
    private final BulkMessageResolver messageResolver;

    public InMemoryBulkStore() {
        this(BulkMessageResolver.defaults());
    }

    public InMemoryBulkStore(BulkMessageResolver messageResolver) {
        this.messageResolver = messageResolver == null ? BulkMessageResolver.defaults() : messageResolver;
    }

    @Override
    public void saveProposal(StoredBulkProposal proposal, List<StoredBulkProposalItem> items) {
        synchronized (lock) {
            proposals.put(proposal.proposalId(), proposal);
            List<StoredBulkProposalItem> sorted = items == null
                    ? new ArrayList<>()
                    : new ArrayList<>(items.stream()
                            .sorted(Comparator.comparingInt(StoredBulkProposalItem::ordinal))
                            .toList());
            proposalItems.put(proposal.proposalId(), sorted);
        }
    }

    @Override
    public Optional<StoredBulkProposal> findProposal(String tenantScope, String resourceKey, UUID proposalId) {
        StoredBulkProposal proposal = proposals.get(proposalId);
        if (proposal == null
                || !proposal.tenantScope().equals(tenantScope)
                || !proposal.resourceKey().equals(resourceKey)) {
            return Optional.empty();
        }
        return Optional.of(proposal);
    }

    @Override
    public CursorPage<StoredBulkProposalItem> findProposalItems(
            String tenantScope,
            String resourceKey,
            UUID proposalId,
            int size,
            Integer afterOrdinal
    ) {
        if (findProposal(tenantScope, resourceKey, proposalId).isEmpty()) {
            return new CursorPage<>(List.of(), null, null, size);
        }
        List<StoredBulkProposalItem> all = proposalItems.getOrDefault(proposalId, List.of());
        List<StoredBulkProposalItem> filtered = all.stream()
                .filter(item -> afterOrdinal == null || item.ordinal() > afterOrdinal)
                .limit(size + 1L)
                .toList();
        boolean hasMore = filtered.size() > size;
        List<StoredBulkProposalItem> page = hasMore ? filtered.subList(0, size) : filtered;
        String next = (hasMore && !page.isEmpty())
                ? KeysetCursorCodec.encode(page.getLast().ordinal())
                : null;
        return new CursorPage<>(page, next, null, size);
    }

    @Override
    public List<StoredBulkProposalItem> findProposalItemsByDecision(
            UUID proposalId,
            BulkProposalItemResult.Decision decision,
            Integer afterOrdinal,
            int limit
    ) {
        return proposalItems.getOrDefault(proposalId, List.of()).stream()
                .filter(item -> item.decision() == decision)
                .filter(item -> afterOrdinal == null || item.ordinal() > afterOrdinal)
                .limit(limit)
                .toList();
    }

    @Override
    public void purgeProposalPlans(UUID proposalId) {
        if (proposalId == null) {
            return;
        }
        synchronized (lock) {
            purgeProposalPlansLocked(proposalId);
        }
    }

    private void purgeProposalPlansLocked(UUID proposalId) {
        StoredBulkProposal proposal = proposals.get(proposalId);
        if (proposal != null && proposal.sharedPlan() != null) {
            proposals.put(proposalId, new StoredBulkProposal(
                    proposal.proposalId(),
                    proposal.tenantScope(),
                    proposal.resourceKey(),
                    proposal.operationId(),
                    proposal.operationRef(),
                    proposal.mode(),
                    proposal.executionMode(),
                    proposal.atomicity(),
                    proposal.status(),
                    proposal.actor(),
                    proposal.correlationId(),
                    proposal.targetCount(),
                    proposal.totals(),
                    proposal.redactedIntent(),
                    null,
                    proposal.diagnostics(),
                    proposal.evidence(),
                    proposal.createdAt(),
                    proposal.expiresAt(),
                    proposal.consumedAt(),
                    proposal.approvalPolicy()
            ));
        }
        List<StoredBulkProposalItem> items = proposalItems.get(proposalId);
        if (items != null && !items.isEmpty()) {
            List<StoredBulkProposalItem> scrubbed = new ArrayList<>(items.size());
            for (StoredBulkProposalItem item : items) {
                scrubbed.add(item.plan() == null
                        ? item
                        : new StoredBulkProposalItem(
                                item.proposalId(),
                                item.ordinal(),
                                item.targetWireId(),
                                item.targetWireIdType(),
                                item.observedVersion(),
                                item.decision(),
                                null,
                                item.facts(),
                                item.diagnostics()
                        ));
            }
            proposalItems.put(proposalId, scrubbed);
        }
    }

    @Override
    public int purgeExpiredProposals(Instant unconsumedCutoff, Instant consumedCutoff, int limit) {
        synchronized (lock) {
            for (StoredBulkProposal proposal : List.copyOf(proposals.values())) {
                boolean expiredUnconsumed = proposal.consumedAt() == null
                        && proposal.expiresAt().isBefore(unconsumedCutoff);
                boolean consumedAndNotActive = proposal.consumedAt() != null
                        && !hasActiveExecutionForProposalLocked(proposal.proposalId());
                if (expiredUnconsumed || consumedAndNotActive) {
                    purgeProposalPlansLocked(proposal.proposalId());
                }
            }
            List<UUID> toDelete = new ArrayList<>();
            for (StoredBulkProposal proposal : proposals.values()) {
                boolean expiredUnconsumed = proposal.consumedAt() == null
                        && proposal.expiresAt().isBefore(unconsumedCutoff);
                boolean expiredConsumed = proposal.consumedAt() != null
                        && proposal.consumedAt().isBefore(consumedCutoff);
                if (expiredUnconsumed || expiredConsumed) {
                    toDelete.add(proposal.proposalId());
                    if (toDelete.size() >= limit) {
                        break;
                    }
                }
            }
            for (UUID id : toDelete) {
                proposals.remove(id);
                proposalItems.remove(id);
            }
            return toDelete.size();
        }
    }

    private boolean hasActiveExecutionForProposalLocked(UUID proposalId) {
        return executions.values().stream()
                .anyMatch(e -> proposalId.equals(e.proposalId())
                        && (e.status() == BulkExecutionStatus.QUEUED
                        || e.status() == BulkExecutionStatus.RUNNING
                        || e.status() == BulkExecutionStatus.CANCEL_REQUESTED));
    }

    @Override
    public ConfirmReservation reserveConfirmation(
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
    ) {
        synchronized (lock) {
            IdempotencyKey key = new IdempotencyKey(tenantScope, actor, operationId, idempotencyKey);
            UUID existingId = executionByIdempotency.get(key);
            if (existingId != null) {
                StoredBulkExecution existing = executions.get(existingId);
                if (existing != null) {
                    return existing.proposalId().equals(proposalId)
                            ? new ConfirmReservation.IdempotentReplay(existing)
                            : new ConfirmReservation.IdempotencyKeyConflict(existing.executionId(), existing.proposalId());
                }
            }

            StoredBulkProposal proposal = proposals.get(proposalId);
            if (proposal == null
                    || !proposal.tenantScope().equals(tenantScope)
                    || !proposal.resourceKey().equals(resourceKey)
                    || !proposal.operationId().equals(operationId)) {
                return new ConfirmReservation.ProposalNotFound();
            }
            if (proposal.consumedAt() != null) {
                return new ConfirmReservation.ProposalAlreadyConsumed(proposal.consumedAt());
            }
            if (proposal.status() != BulkProposalStatus.READY) {
                return new ConfirmReservation.ProposalBlocked();
            }
            if (!proposal.expiresAt().isAfter(now)) {
                purgeProposalPlansLocked(proposalId);
                return new ConfirmReservation.ProposalExpired(proposal.expiresAt());
            }

            if (maxConcurrentGlobal > 0) {
                long activeGlobal = countActiveExecutions(null);
                if (activeGlobal >= maxConcurrentGlobal) {
                    return new ConfirmReservation.ConcurrencyLimitExceeded(
                            true, activeGlobal, maxConcurrentGlobal);
                }
            }
            if (maxConcurrentPerTenant > 0) {
                long activeTenant = countActiveExecutions(tenantScope);
                if (activeTenant >= maxConcurrentPerTenant) {
                    return new ConfirmReservation.ConcurrencyLimitExceeded(
                            false, activeTenant, maxConcurrentPerTenant);
                }
            }

            StoredBulkProposal consumed = new StoredBulkProposal(
                    proposal.proposalId(),
                    proposal.tenantScope(),
                    proposal.resourceKey(),
                    proposal.operationId(),
                    proposal.operationRef(),
                    proposal.mode(),
                    proposal.executionMode(),
                    proposal.atomicity(),
                    proposal.status(),
                    proposal.actor(),
                    proposal.correlationId(),
                    proposal.targetCount(),
                    proposal.totals(),
                    proposal.redactedIntent(),
                    proposal.sharedPlan(),
                    proposal.diagnostics(),
                    proposal.evidence(),
                    proposal.createdAt(),
                    proposal.expiresAt(),
                    now,
                    proposal.approvalPolicy()
            );
            proposals.put(proposalId, consumed);

            UUID executionId = UUID.randomUUID();
            BulkExecutionTotals initialTotals = new BulkExecutionTotals(
                    proposal.targetCount(), proposal.targetCount(), 0, 0, 0, 0, 0, 0, 0);
            StoredBulkExecution execution = new StoredBulkExecution(
                    executionId,
                    proposalId,
                    tenantScope,
                    resourceKey,
                    operationId,
                    proposal.operationRef(),
                    idempotencyKey,
                    proposal.mode(),
                    proposal.executionMode(),
                    proposal.atomicity(),
                    BulkExecutionStatus.RUNNING,
                    actor,
                    correlationId,
                    ownerInstanceId,
                    leaseExpiresAt,
                    null,
                    initialTotals,
                    List.of(),
                    now,
                    now,
                    null,
                    proposal.actor()
            );
            executions.put(executionId, execution);
            executionItems.put(executionId, new ArrayList<>());
            executionByIdempotency.put(key, executionId);
            return new ConfirmReservation.Reserved(consumed, execution);
        }
    }

    @Override
    public long countActiveExecutions(String tenantScope) {
        return executions.values().stream()
                .filter(e -> e.status() == BulkExecutionStatus.QUEUED
                        || e.status() == BulkExecutionStatus.RUNNING
                        || e.status() == BulkExecutionStatus.CANCEL_REQUESTED)
                .filter(e -> tenantScope == null || e.tenantScope().equals(tenantScope))
                .count();
    }

    @Override
    public void recordItemResult(UUID executionId, StoredBulkExecutionItem item) {
        synchronized (lock) {
            executionItems.computeIfAbsent(executionId, ignored -> new ArrayList<>()).add(item);
        }
    }

    @Override
    public void appendItemResults(UUID executionId, List<StoredBulkExecutionItem> items) {
        if (items == null || items.isEmpty()) {
            return;
        }
        synchronized (lock) {
            List<StoredBulkExecutionItem> list =
                    executionItems.computeIfAbsent(executionId, ignored -> new ArrayList<>());
            list.addAll(items);
            list.sort(Comparator.comparingInt(StoredBulkExecutionItem::ordinal));
        }
    }

    @Override
    public boolean updateExecution(
            UUID executionId,
            BulkExecutionStatus status,
            BulkExecutionTotals totals,
            List<ResourceCommandMessage> diagnostics,
            Long batchJobExecutionId,
            Instant leaseExpiresAt,
            Instant updatedAt,
            Instant terminalAt
    ) {
        synchronized (lock) {
            StoredBulkExecution current = executions.get(executionId);
            if (current == null
                    || (current.status() != BulkExecutionStatus.QUEUED
                    && current.status() != BulkExecutionStatus.RUNNING
                    && current.status() != BulkExecutionStatus.CANCEL_REQUESTED)) {
                return false;
            }
            Instant effectiveUpdatedAt = updatedAt.isBefore(current.createdAt()) ? current.createdAt() : updatedAt;
            Instant effectiveTerminalAt = terminalAt != null && terminalAt.isBefore(current.createdAt())
                    ? current.createdAt()
                    : terminalAt;
            executions.put(executionId, new StoredBulkExecution(
                    current.executionId(),
                    current.proposalId(),
                    current.tenantScope(),
                    current.resourceKey(),
                    current.operationId(),
                    current.operationRef(),
                    current.idempotencyKey(),
                    current.mode(),
                    current.executionMode(),
                    current.atomicity(),
                    status,
                    current.actor(),
                    current.correlationId(),
                    current.ownerInstanceId(),
                    leaseExpiresAt,
                    batchJobExecutionId,
                    totals,
                    diagnostics == null ? List.of() : List.copyOf(diagnostics),
                    current.createdAt(),
                    effectiveUpdatedAt,
                    effectiveTerminalAt,
                    current.proposalActor()
            ));
            return true;
        }
    }

    @Override
    public boolean syncReconciliationTotals(
            UUID executionId,
            BulkExecutionTotals totals,
            Instant updatedAt
    ) {
        synchronized (lock) {
            StoredBulkExecution current = executions.get(executionId);
            if (current == null || current.status() != BulkExecutionStatus.RECONCILIATION_REQUIRED) {
                return false;
            }
            Instant effectiveUpdatedAt = updatedAt.isBefore(current.createdAt()) ? current.createdAt() : updatedAt;
            executions.put(executionId, new StoredBulkExecution(
                    current.executionId(),
                    current.proposalId(),
                    current.tenantScope(),
                    current.resourceKey(),
                    current.operationId(),
                    current.operationRef(),
                    current.idempotencyKey(),
                    current.mode(),
                    current.executionMode(),
                    current.atomicity(),
                    current.status(),
                    current.actor(),
                    current.correlationId(),
                    current.ownerInstanceId(),
                    current.leaseExpiresAt(),
                    current.batchJobExecutionId(),
                    totals,
                    current.diagnostics(),
                    current.createdAt(),
                    effectiveUpdatedAt,
                    current.terminalAt(),
                    current.proposalActor()
            ));
            return true;
        }
    }

    @Override
    public Optional<StoredBulkExecution> findExecution(String tenantScope, String resourceKey, UUID executionId) {
        StoredBulkExecution execution = executions.get(executionId);
        if (execution == null
                || !execution.tenantScope().equals(tenantScope)
                || !execution.resourceKey().equals(resourceKey)) {
            return Optional.empty();
        }
        return Optional.of(execution);
    }

    @Override
    public boolean isCancelRequested(UUID executionId) {
        StoredBulkExecution execution = executions.get(executionId);
        return execution != null && execution.status() == BulkExecutionStatus.CANCEL_REQUESTED;
    }

    @Override
    public CursorPage<StoredBulkExecutionItem> findExecutionItems(
            String tenantScope,
            String resourceKey,
            UUID executionId,
            int size,
            Integer afterOrdinal
    ) {
        if (findExecution(tenantScope, resourceKey, executionId).isEmpty()) {
            return new CursorPage<>(List.of(), null, null, size);
        }
        List<StoredBulkExecutionItem> snapshot;
        synchronized (lock) {
            snapshot = List.copyOf(executionItems.getOrDefault(executionId, List.of()));
        }
        List<StoredBulkExecutionItem> filtered = snapshot.stream()
                .sorted(Comparator.comparingInt(StoredBulkExecutionItem::ordinal))
                .filter(item -> afterOrdinal == null || item.ordinal() > afterOrdinal)
                .limit(size + 1L)
                .toList();
        boolean hasMore = filtered.size() > size;
        List<StoredBulkExecutionItem> page = hasMore ? filtered.subList(0, size) : filtered;
        String next = (hasMore && !page.isEmpty())
                ? KeysetCursorCodec.encode(page.getLast().ordinal())
                : null;
        return new CursorPage<>(page, next, null, size);
    }

    @Override
    public boolean markCancelRequested(String tenantScope, String resourceKey, UUID executionId, Instant now) {
        synchronized (lock) {
            StoredBulkExecution current = executions.get(executionId);
            if (current == null
                    || !current.tenantScope().equals(tenantScope)
                    || !current.resourceKey().equals(resourceKey)) {
                return false;
            }
            if (current.status() != BulkExecutionStatus.QUEUED && current.status() != BulkExecutionStatus.RUNNING) {
                return false;
            }
            Instant effectiveNow = now.isBefore(current.createdAt()) ? current.createdAt() : now;
            executions.put(executionId, new StoredBulkExecution(
                    current.executionId(),
                    current.proposalId(),
                    current.tenantScope(),
                    current.resourceKey(),
                    current.operationId(),
                    current.operationRef(),
                    current.idempotencyKey(),
                    current.mode(),
                    current.executionMode(),
                    current.atomicity(),
                    BulkExecutionStatus.CANCEL_REQUESTED,
                    current.actor(),
                    current.correlationId(),
                    current.ownerInstanceId(),
                    current.leaseExpiresAt(),
                    current.batchJobExecutionId(),
                    current.totals(),
                    current.diagnostics(),
                    current.createdAt(),
                    effectiveNow,
                    current.terminalAt(),
                    current.proposalActor()
            ));
            return true;
        }
    }

    @Override
    public boolean renewLease(
            UUID executionId,
            String ownerInstanceId,
            Instant leaseExpiresAt,
            Instant updatedAt
    ) {
        if (ownerInstanceId == null || ownerInstanceId.isBlank()) {
            return false;
        }
        synchronized (lock) {
            StoredBulkExecution current = executions.get(executionId);
            if (current == null
                    || !ownerInstanceId.equals(current.ownerInstanceId())
                    || (current.status() != BulkExecutionStatus.QUEUED
                    && current.status() != BulkExecutionStatus.RUNNING
                    && current.status() != BulkExecutionStatus.CANCEL_REQUESTED)) {
                return false;
            }
            Instant effectiveUpdatedAt = updatedAt.isBefore(current.createdAt()) ? current.createdAt() : updatedAt;
            executions.put(executionId, new StoredBulkExecution(
                    current.executionId(),
                    current.proposalId(),
                    current.tenantScope(),
                    current.resourceKey(),
                    current.operationId(),
                    current.operationRef(),
                    current.idempotencyKey(),
                    current.mode(),
                    current.executionMode(),
                    current.atomicity(),
                    current.status(),
                    current.actor(),
                    current.correlationId(),
                    current.ownerInstanceId(),
                    leaseExpiresAt,
                    current.batchJobExecutionId(),
                    current.totals(),
                    current.diagnostics(),
                    current.createdAt(),
                    effectiveUpdatedAt,
                    current.terminalAt(),
                    current.proposalActor()
            ));
            return true;
        }
    }

    @Override
    public int reconcileExpiredLeases(Instant leaseCutoff, Instant now, int limit) {
        if (limit <= 0) {
            return 0;
        }
        synchronized (lock) {
            int count = 0;
            for (var entry : executions.entrySet()) {
                StoredBulkExecution current = entry.getValue();
                if ((current.status() == BulkExecutionStatus.RUNNING
                        || current.status() == BulkExecutionStatus.CANCEL_REQUESTED)
                        && current.leaseExpiresAt() != null
                        && current.leaseExpiresAt().isBefore(leaseCutoff)) {
                    Instant effectiveNow = now.isBefore(current.createdAt()) ? current.createdAt() : now;
                    BulkExecutionTotals reconciledTotals = reconcileTotalsFromItems(
                            current.totals(), executionItems.getOrDefault(entry.getKey(), List.of()));
                    entry.setValue(new StoredBulkExecution(
                            current.executionId(),
                            current.proposalId(),
                            current.tenantScope(),
                            current.resourceKey(),
                            current.operationId(),
                            current.operationRef(),
                            current.idempotencyKey(),
                            current.mode(),
                            current.executionMode(),
                            current.atomicity(),
                            BulkExecutionStatus.RECONCILIATION_REQUIRED,
                            current.actor(),
                            current.correlationId(),
                            current.ownerInstanceId(),
                            null,
                            current.batchJobExecutionId(),
                            reconciledTotals,
                            List.of(new ResourceCommandMessage(
                                    ResourceCommandErrorCategory.UNAVAILABLE,
                                    "BULK_LEASE_EXPIRED",
                                    messageResolver.resolve(
                                            "praxis.bulk.execution.lease.expired",
                                            "Execution worker lease expired before completion; reconciliation required."),
                                    null,
                                    Map.of())),
                            current.createdAt(),
                            effectiveNow,
                            null,
                            current.proposalActor()
                    ));
                    count++;
                    if (count >= limit) {
                        break;
                    }
                }
            }
            return count;
        }
    }

    private static BulkExecutionTotals reconcileTotalsFromItems(
            BulkExecutionTotals existing,
            List<StoredBulkExecutionItem> items
    ) {
        if (items == null || items.isEmpty()) {
            return existing;
        }
        long confirmed = 0;
        long unchanged = 0;
        long denied = 0;
        long invalid = 0;
        long conflict = 0;
        long notProcessed = 0;
        long unknown = 0;
        for (StoredBulkExecutionItem item : items) {
            switch (item.status()) {
                case CONFIRMED -> confirmed++;
                case UNCHANGED -> unchanged++;
                case DENIED -> denied++;
                case INVALID -> invalid++;
                case CONFLICT -> conflict++;
                case NOT_PROCESSED -> notProcessed++;
                case UNKNOWN -> unknown++;
            }
        }
        long processed = confirmed + unchanged + denied + invalid + conflict + notProcessed + unknown;
        long targetCount = Math.max(existing.targetCount(), processed);
        long pending = Math.max(0L, targetCount - processed);
        return new BulkExecutionTotals(
                targetCount, pending, confirmed, unchanged, denied, invalid, conflict, notProcessed, unknown);
    }

    @Override
    public int purgeTerminated(Instant terminalCutoff, int limit) {
        if (limit <= 0) {
            return 0;
        }
        synchronized (lock) {
            List<UUID> toDelete = new ArrayList<>();
            for (StoredBulkExecution exec : executions.values()) {
                if (exec.terminalAt() != null && exec.terminalAt().isBefore(terminalCutoff)) {
                    toDelete.add(exec.executionId());
                    if (toDelete.size() >= limit) {
                        break;
                    }
                }
            }
            for (UUID id : toDelete) {
                deleteExecutionInternal(id);
            }
            return toDelete.size();
        }
    }

    @Override
    public int purgeStaleReconciliations(Instant reconciliationCutoff, int limit) {
        if (limit <= 0) {
            return 0;
        }
        synchronized (lock) {
            List<UUID> toDelete = new ArrayList<>();
            for (StoredBulkExecution exec : executions.values()) {
                if (exec.status() == BulkExecutionStatus.RECONCILIATION_REQUIRED
                        && exec.updatedAt().isBefore(reconciliationCutoff)) {
                    toDelete.add(exec.executionId());
                    if (toDelete.size() >= limit) {
                        break;
                    }
                }
            }
            for (UUID id : toDelete) {
                deleteExecutionInternal(id);
            }
            return toDelete.size();
        }
    }

    private void deleteExecutionInternal(UUID id) {
        StoredBulkExecution removed = executions.remove(id);
        executionItems.remove(id);
        if (removed != null) {
            executionByIdempotency.remove(new IdempotencyKey(
                    removed.tenantScope(), removed.actor(), removed.operationId(), removed.idempotencyKey()));
        }
    }
}
