package org.praxisplatform.bulk.engine;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.praxisplatform.bulk.api.BulkExecutionException;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.bulk.autoconfig.PraxisBulkProperties;
import org.praxisplatform.bulk.model.StoredBulkExecution;
import org.praxisplatform.bulk.model.StoredBulkExecutionItem;
import org.praxisplatform.bulk.model.StoredBulkProposal;
import org.praxisplatform.bulk.model.StoredBulkProposalItem;
import org.praxisplatform.bulk.model.WireIdType;
import org.praxisplatform.bulk.spi.BulkAtomicCommandHandler;
import org.praxisplatform.bulk.spi.BulkAuthorizationGuard;
import org.praxisplatform.bulk.spi.BulkDiagnosticTranslator;
import org.praxisplatform.bulk.spi.BulkDomainCreateAdapter;
import org.praxisplatform.bulk.spi.BulkExecutionStore;
import org.praxisplatform.bulk.spi.BulkExecutor;
import org.praxisplatform.bulk.spi.BulkIntentRedactor;
import org.praxisplatform.bulk.spi.BulkProposalStore;
import org.praxisplatform.bulk.spi.BulkResourceBinding;
import org.praxisplatform.bulk.store.jdbc.JdbcBulkStore;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.bulk.BulkDomainCommandAdapter;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkExecutionStatus;
import org.praxisplatform.uischema.bulk.BulkExecutionTotals;
import org.praxisplatform.uischema.bulk.BulkIdentityCodec;
import org.praxisplatform.uischema.bulk.BulkItemStatus;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposalItemResult;
import org.praxisplatform.uischema.command.ResourceCommandErrorCategory;
import org.praxisplatform.uischema.command.ResourceCommandMessage;
import org.praxisplatform.uischema.service.base.ResourceMutationContext;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Synchronous Spring executor using {@link PlatformTransactionManager} directly:
 * {@code PROPAGATION_REQUIRES_NEW} + incremental receipt persistence for {@code PER_ITEM}, and
 * {@code PROPAGATION_REQUIRES_NEW} + complete rollback handling for {@code ATOMIC}.
 */
public class SpringSyncBulkExecutor implements BulkExecutor {

    private static final int STREAM_BATCH_SIZE = 250;

    private final PlatformTransactionManager hostTransactionManager;
    private final BulkProposalStore proposalStore;
    private final BulkExecutionStore executionStore;
    private final BulkAuthorizationGuard authorizationGuard;
    private final BulkDiagnosticTranslator diagnosticTranslator;
    private final PraxisBulkProperties properties;
    private final boolean allowNestedLeaseRenewal;
    private final BulkMessageResolver messageResolver;
    private final BulkIntentRedactor intentRedactor;

    public SpringSyncBulkExecutor(
            PlatformTransactionManager hostTransactionManager,
            BulkProposalStore proposalStore,
            BulkExecutionStore executionStore,
            BulkAuthorizationGuard authorizationGuard,
            BulkDiagnosticTranslator diagnosticTranslator,
            PraxisBulkProperties properties
    ) {
        this(
                hostTransactionManager,
                proposalStore,
                executionStore,
                authorizationGuard,
                diagnosticTranslator,
                properties,
                !(executionStore instanceof JdbcBulkStore),
                BulkMessageResolver.defaults(),
                null
        );
    }

    public SpringSyncBulkExecutor(
            PlatformTransactionManager hostTransactionManager,
            BulkProposalStore proposalStore,
            BulkExecutionStore executionStore,
            BulkAuthorizationGuard authorizationGuard,
            BulkDiagnosticTranslator diagnosticTranslator,
            PraxisBulkProperties properties,
            boolean allowNestedLeaseRenewal
    ) {
        this(
                hostTransactionManager,
                proposalStore,
                executionStore,
                authorizationGuard,
                diagnosticTranslator,
                properties,
                allowNestedLeaseRenewal,
                BulkMessageResolver.defaults(),
                null
        );
    }

    public SpringSyncBulkExecutor(
            PlatformTransactionManager hostTransactionManager,
            BulkProposalStore proposalStore,
            BulkExecutionStore executionStore,
            BulkAuthorizationGuard authorizationGuard,
            BulkDiagnosticTranslator diagnosticTranslator,
            PraxisBulkProperties properties,
            boolean allowNestedLeaseRenewal,
            BulkMessageResolver messageResolver
    ) {
        this(
                hostTransactionManager,
                proposalStore,
                executionStore,
                authorizationGuard,
                diagnosticTranslator,
                properties,
                allowNestedLeaseRenewal,
                messageResolver,
                null
        );
    }

    public SpringSyncBulkExecutor(
            PlatformTransactionManager hostTransactionManager,
            BulkProposalStore proposalStore,
            BulkExecutionStore executionStore,
            BulkAuthorizationGuard authorizationGuard,
            BulkDiagnosticTranslator diagnosticTranslator,
            PraxisBulkProperties properties,
            boolean allowNestedLeaseRenewal,
            BulkMessageResolver messageResolver,
            BulkIntentRedactor intentRedactor
    ) {
        this.hostTransactionManager = Objects.requireNonNull(hostTransactionManager, "hostTransactionManager");
        this.proposalStore = Objects.requireNonNull(proposalStore, "proposalStore");
        this.executionStore = Objects.requireNonNull(executionStore, "executionStore");
        this.authorizationGuard = Objects.requireNonNull(authorizationGuard, "authorizationGuard");
        this.diagnosticTranslator = Objects.requireNonNull(diagnosticTranslator, "diagnosticTranslator");
        this.properties = Objects.requireNonNull(properties, "properties");
        this.allowNestedLeaseRenewal = allowNestedLeaseRenewal;
        this.messageResolver = messageResolver == null ? BulkMessageResolver.defaults() : messageResolver;
        this.intentRedactor = intentRedactor == null ? new DefaultBulkIntentRedactor(new ObjectMapper()) : intentRedactor;
    }

    @Override
    public boolean supports(BulkExecutionMode executionMode) {
        return executionMode == BulkExecutionMode.SYNC;
    }

    @Override
    public <ID, F> BulkExecution execute(
            BulkOperationContext context,
            BulkResourceBinding<ID, F> binding,
            StoredBulkProposal proposal,
            StoredBulkExecution reservedExecution
    ) {
        List<StoredBulkProposalItem> items = loadAllExecutableItems(proposal.proposalId());
        if (items.size() != proposal.targetCount()) {
            throw BulkExecutionException.unavailable(
                    "Stored proposal items do not match the expected target count.");
        }
        if (reservedExecution.atomicity() == ActionCollectionAtomicity.ATOMIC) {
            return executeAtomic(context, binding, reservedExecution, items);
        }
        return executePerItem(context, binding, reservedExecution, items);
    }

    private List<StoredBulkProposalItem> loadAllExecutableItems(java.util.UUID proposalId) {
        List<StoredBulkProposalItem> collected = new ArrayList<>();
        Integer cursor = null;
        while (true) {
            List<StoredBulkProposalItem> page = proposalStore.findProposalItemsByDecision(
                    proposalId, BulkProposalItemResult.Decision.EXECUTABLE, cursor, STREAM_BATCH_SIZE);
            if (page.isEmpty()) {
                break;
            }
            collected.addAll(page);
            cursor = page.getLast().ordinal();
            if (page.size() < STREAM_BATCH_SIZE) {
                break;
            }
        }
        return collected;
    }

    private <ID, F> BulkExecution executePerItem(
            BulkOperationContext context,
            BulkResourceBinding<ID, F> binding,
            StoredBulkExecution execution,
            List<StoredBulkProposalItem> items
    ) {
        long confirmed = 0;
        long unchanged = 0;
        long denied = 0;
        long invalid = 0;
        long conflict = 0;
        long notProcessed = 0;
        long unknown = 0;
        boolean cancelled = false;

        int deadlineSeconds = unitDeadlineSeconds(execution.operationId());
        TransactionTemplate txTemplate = new TransactionTemplate(hostTransactionManager);
        txTemplate.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        txTemplate.setTimeout(deadlineSeconds);
        Instant referenceInstant = Instant.now();
        Duration leaseDuration = properties.getExecutionLeaseDuration();
        long renewIntervalMillis = Math.max(1_000L, leaseDuration.toMillis() / 2L);
        Instant nextRenewalAt = referenceInstant.plusMillis(renewIntervalMillis);
        boolean leaseLost = false;

        try {
            for (int i = 0; i < items.size(); i++) {
                Instant loopNow = Instant.now();
                if (!loopNow.isBefore(nextRenewalAt)) {
                    boolean renewed = executionStore.renewLease(
                            execution.executionId(),
                            execution.ownerInstanceId(),
                            loopNow.plus(leaseDuration),
                            loopNow
                    );
                    if (!renewed) {
                        leaseLost = true;
                        break;
                    }
                    nextRenewalAt = loopNow.plusMillis(renewIntervalMillis);
                }

                if (executionStore.isCancelRequested(execution.executionId())) {
                    cancelled = true;
                    ResourceCommandMessage cancelMsg = new ResourceCommandMessage(
                            ResourceCommandErrorCategory.UNAVAILABLE,
                            "BULK_EXECUTION_CANCELLED",
                            messageResolver.resolve(
                                    "praxis.bulk.execution.cancelled",
                                    "Bulk execution was cancelled before this target was processed."),
                            null,
                            Map.of()
                    );
                    Instant cancelNow = Instant.now();
                    List<StoredBulkExecutionItem> cancelledItems = new ArrayList<>(items.size() - i);
                    for (int j = i; j < items.size(); j++) {
                        StoredBulkProposalItem remaining = items.get(j);
                        cancelledItems.add(new StoredBulkExecutionItem(
                                execution.executionId(),
                                remaining.ordinal(),
                                remaining.targetWireId(),
                                remaining.targetWireIdType(),
                                BulkItemStatus.NOT_PROCESSED,
                                intentRedactor.redactFacts(context, remaining.facts()),
                                List.of(cancelMsg),
                                cancelNow
                        ));
                    }
                    executionStore.appendItemResults(execution.executionId(), cancelledItems);
                    notProcessed += cancelledItems.size();
                    break;
                }

                StoredBulkProposalItem item = items.get(i);
                ItemOutcome outcome;
                try {
                    outcome = txTemplate.execute(status -> {
                        try {
                            return applySingleTarget(context, execution, binding, item, referenceInstant);
                        } catch (Exception failure) {
                            status.setRollbackOnly();
                            var translated = diagnosticTranslator.translate(context, failure);
                            return new ItemOutcome(translated.itemStatus(), List.of(translated.message()));
                        }
                    });
                } catch (Exception commitOrTxFailure) {
                    var translated = diagnosticTranslator.translate(context, commitOrTxFailure);
                    outcome = new ItemOutcome(translated.itemStatus(), List.of(translated.message()));
                }

                if (outcome == null) {
                    outcome = new ItemOutcome(
                            BulkItemStatus.INVALID,
                            List.of(new ResourceCommandMessage(
                                    ResourceCommandErrorCategory.UNEXPECTED_SANITIZED,
                                    "BULK_TARGET_INVALID",
                                    messageResolver.resolve(
                                            "praxis.bulk.execution.no.outcome",
                                            "Target execution produced no outcome."),
                                    null,
                                    Map.of()))
                    );
                }

                StoredBulkExecutionItem itemRecord = new StoredBulkExecutionItem(
                        execution.executionId(),
                        item.ordinal(),
                        item.targetWireId(),
                        item.targetWireIdType(),
                        outcome.status(),
                        intentRedactor.redactFacts(context, item.facts()),
                        intentRedactor.redactDiagnostics(context, outcome.diagnostics()),
                        Instant.now(),
                        outcome.createdWireId()
                );
                try {
                    executionStore.recordItemResult(execution.executionId(), itemRecord);
                } catch (Throwable recordFailure) {
                    // Transaction already committed/completed; avoid miscounting it as pending on crash.
                    unknown++;
                    throw recordFailure;
                }

                switch (outcome.status()) {
                    case CONFIRMED -> confirmed++;
                    case UNCHANGED -> unchanged++;
                    case DENIED -> denied++;
                    case INVALID -> invalid++;
                    case CONFLICT -> conflict++;
                    case NOT_PROCESSED -> notProcessed++;
                    case UNKNOWN -> unknown++;
                }
            }
        } catch (Throwable unexpected) {
            persistPartialReconciliation(
                    execution, items.size(), confirmed, unchanged, denied, invalid, conflict, notProcessed, unknown);
            throw unexpected;
        }

        if (leaseLost) {
            long processed = confirmed + unchanged + denied + invalid + conflict + notProcessed + unknown;
            long pending = Math.max(0L, items.size() - processed);
            BulkExecutionTotals partialTotals = new BulkExecutionTotals(
                    items.size(), pending, confirmed, unchanged, denied, invalid, conflict, notProcessed, unknown);
            Instant syncNow = Instant.now();
            if (syncNow.isBefore(execution.createdAt())) {
                syncNow = execution.createdAt();
            }
            executionStore.syncReconciliationTotals(execution.executionId(), partialTotals, syncNow);
            return executionStore.findExecution(execution.tenantScope(), execution.resourceKey(), execution.executionId())
                    .map(StoredBulkExecution::toPublicExecution)
                    .orElseThrow(() -> BulkExecutionException.conflict(
                            "BULK_LEASE_LOST",
                            messageResolver.resolve(
                                    "praxis.bulk.execution.lease.lost",
                                    "Bulk execution lost active ownership lease.")));
        }

        BulkExecutionTotals totals = new BulkExecutionTotals(
                items.size(), 0, confirmed, unchanged, denied, invalid, conflict, notProcessed, unknown);
        BulkExecutionStatus effectiveStatus;
        List<ResourceCommandMessage> execDiagnostics;
        if (unknown > 0) {
            effectiveStatus = BulkExecutionStatus.RECONCILIATION_REQUIRED;
            execDiagnostics = List.of(new ResourceCommandMessage(
                    ResourceCommandErrorCategory.UNAVAILABLE,
                    "BULK_UNKNOWN_OUTCOMES",
                    messageResolver.resolve(
                            "praxis.bulk.execution.unknown.outcomes",
                            "Execution produced unknown item outcomes; reconciliation required."),
                    null,
                    Map.of()
            ));
        } else if (cancelled && notProcessed > 0) {
            effectiveStatus = BulkExecutionStatus.CANCELLED;
            execDiagnostics = List.of();
        } else if (totals.failures() > 0) {
            effectiveStatus = BulkExecutionStatus.COMPLETED_WITH_ERRORS;
            execDiagnostics = List.of();
        } else {
            effectiveStatus = BulkExecutionStatus.COMPLETED;
            execDiagnostics = List.of();
        }

        List<ResourceCommandMessage> safeExecDiagnostics =
                intentRedactor.redactDiagnostics(context, execDiagnostics);
        Instant updatedAt = Instant.now();
        if (updatedAt.isBefore(execution.createdAt())) {
            updatedAt = execution.createdAt();
        }
        Instant terminalAt = effectiveStatus.terminal() ? updatedAt : null;
        boolean updated = executionStore.updateExecution(
                execution.executionId(),
                effectiveStatus,
                totals,
                safeExecDiagnostics,
                execution.batchJobExecutionId(),
                null,
                updatedAt,
                terminalAt
        );
        if (!updated) {
            executionStore.syncReconciliationTotals(execution.executionId(), totals, updatedAt);
        }
        var persistedAfterUpdate = executionStore.findExecution(
                execution.tenantScope(), execution.resourceKey(), execution.executionId());
        if (persistedAfterUpdate.isPresent()
                && persistedAfterUpdate.get().status() == BulkExecutionStatus.RECONCILIATION_REQUIRED
                && effectiveStatus != BulkExecutionStatus.RECONCILIATION_REQUIRED) {
            return persistedAfterUpdate.get().toPublicExecution();
        }
        return new BulkExecution(
                execution.executionId().toString(),
                execution.proposalId().toString(),
                execution.operationRef(),
                execution.mode(),
                execution.executionMode(),
                execution.atomicity(),
                effectiveStatus,
                execution.createdAt(),
                updatedAt,
                terminalAt,
                totals,
                safeExecDiagnostics
        );
    }

    private void persistPartialReconciliation(
            StoredBulkExecution execution,
            int targetCount,
            long confirmed,
            long unchanged,
            long denied,
            long invalid,
            long conflict,
            long notProcessed,
            long unknown
    ) {
        try {
            long processed = confirmed + unchanged + denied + invalid + conflict + notProcessed + unknown;
            long pending = Math.max(0L, targetCount - processed);
            BulkExecutionTotals partialTotals = new BulkExecutionTotals(
                    targetCount, pending, confirmed, unchanged, denied, invalid, conflict, notProcessed, unknown);
            Instant updatedAt = Instant.now();
            if (updatedAt.isBefore(execution.createdAt())) {
                updatedAt = execution.createdAt();
            }
            boolean updated = executionStore.updateExecution(
                    execution.executionId(),
                    BulkExecutionStatus.RECONCILIATION_REQUIRED,
                    partialTotals,
                    List.of(new ResourceCommandMessage(
                            ResourceCommandErrorCategory.UNEXPECTED_SANITIZED,
                            "BULK_EXECUTION_INTERRUPTED",
                            messageResolver.resolve(
                                    "praxis.bulk.execution.summary.interrupted",
                                    "Bulk execution failed unexpectedly; reconciliation required."),
                            null,
                            Map.of()
                    )),
                    execution.batchJobExecutionId(),
                    null,
                    updatedAt,
                    null
            );
            if (!updated) {
                executionStore.syncReconciliationTotals(execution.executionId(), partialTotals, updatedAt);
            }
        } catch (RuntimeException ignored) {
            // Preserve original exception when recovery update fails.
        }
    }

    private <ID, F> BulkExecution executeAtomic(
            BulkOperationContext context,
            BulkResourceBinding<ID, F> binding,
            StoredBulkExecution execution,
            List<StoredBulkProposalItem> items
    ) {
        Duration leaseDuration = properties.getExecutionLeaseDuration();
        int rawTimeout = Math.max(5, unitDeadlineSeconds(execution.operationId()) * Math.max(1, items.size()));
        long leaseSeconds = leaseDuration.toSeconds();
        int timeoutSeconds;
        if (allowNestedLeaseRenewal) {
            timeoutSeconds = leaseSeconds > 5
                    ? Math.min(rawTimeout, (int) Math.min(Integer.MAX_VALUE, Math.max(5L, leaseSeconds - 2L)))
                    : rawTimeout;
        } else {
            long sharedBudget = leaseSeconds > 5
                    ? Math.max(5L, leaseSeconds / 2L)
                    : Math.max(1L, leaseSeconds);
            timeoutSeconds = (int) Math.min(rawTimeout, Math.min(Integer.MAX_VALUE, sharedBudget));
            if (!renewLeaseBeforeCommit(execution, leaseDuration)) {
                return executionStore.findExecution(
                                execution.tenantScope(), execution.resourceKey(), execution.executionId())
                        .map(StoredBulkExecution::toPublicExecution)
                        .orElseThrow(() -> BulkExecutionException.conflict(
                                "BULK_LEASE_LOST",
                                messageResolver.resolve(
                                        "praxis.bulk.execution.lease.lost",
                                        "Bulk execution lost active ownership lease.")));
            }
        }
        TransactionTemplate txTemplate = new TransactionTemplate(hostTransactionManager);
        txTemplate.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        txTemplate.setTimeout(timeoutSeconds);
        Instant referenceInstant = Instant.now();

        AtomicBatchResult batchResult;
        try {
            batchResult = txTemplate.execute(status -> {
                try {
                    if (execution.mode() != BulkMode.BULK_CREATE) {
                        for (int i = 0; i < items.size(); i++) {
                            StoredBulkProposalItem item = items.get(i);
                            ID domainId = decodeDomainId(binding.identityCodec(), item.wireIdentity());
                            boolean allowed;
                            try {
                                allowed = authorizationGuard.isTargetAllowed(context, domainId);
                            } catch (RuntimeException failure) {
                                if (DefaultBulkDiagnosticTranslator.serviceUnavailableCode(failure) == null) {
                                    throw failure;
                                }
                                status.setRollbackOnly();
                                var translated = diagnosticTranslator.translate(context, failure);
                                return AtomicBatchResult.rolledBackAt(items, i, translated.itemStatus(),
                                        List.of(translated.message()), messageResolver);
                            }
                            if (!allowed) {
                                status.setRollbackOnly();
                                return AtomicBatchResult.rolledBackAt(
                                        items,
                                        i,
                                        BulkItemStatus.DENIED,
                                        List.of(new ResourceCommandMessage(
                                                ResourceCommandErrorCategory.PERMISSION,
                                                "BULK_TARGET_UNAVAILABLE",
                                                messageResolver.resolve(
                                                        "praxis.bulk.execution.atomic.unauthorized",
                                                        "Target is not authorized for atomic bulk execution."),
                                                null,
                                                Map.of())),
                                        messageResolver
                                );
                            }
                        }
                    }

                    BulkAtomicCommandHandler<ID> atomicHandler = execution.mode() == BulkMode.DOMAIN_COMMAND
                            ? binding.atomicCommandHandlers().get(execution.operationId())
                            : null;
                    if (atomicHandler != null) {
                        List<BulkAtomicCommandHandler.TargetInput<ID>> inputs = new ArrayList<>(items.size());
                        for (StoredBulkProposalItem item : items) {
                            inputs.add(new BulkAtomicCommandHandler.TargetInput<>(
                                    item.ordinal(),
                                    decodeDomainId(binding.identityCodec(), item.wireIdentity()),
                                    item.observedVersion(),
                                    item.plan()
                            ));
                        }
                        Map<Integer, BulkItemStatus> outcomes = Objects.requireNonNullElse(
                                atomicHandler.executeAtomic(context, inputs), Map.of());
                        Map<Integer, ItemOutcome> perOrdinal = new LinkedHashMap<>();
                        for (int i = 0; i < items.size(); i++) {
                            StoredBulkProposalItem item = items.get(i);
                            BulkItemStatus itemStatus = outcomes.getOrDefault(item.ordinal(), BulkItemStatus.CONFIRMED);
                            if (itemStatus != BulkItemStatus.CONFIRMED && itemStatus != BulkItemStatus.UNCHANGED) {
                                status.setRollbackOnly();
                                return AtomicBatchResult.rolledBackAt(
                                        items,
                                        i,
                                        itemStatus,
                                        List.of(new ResourceCommandMessage(
                                                ResourceCommandErrorCategory.VALIDATION,
                                                "BULK_ATOMIC_ITEM_FAILED",
                                                messageResolver.resolve(
                                                        "praxis.bulk.execution.atomic.item.failed",
                                                        new Object[]{itemStatus},
                                                        "Atomic bulk handler returned non-success status " + itemStatus + "."),
                                                null,
                                                Map.of())),
                                        messageResolver
                                );
                            }
                            perOrdinal.put(item.ordinal(), new ItemOutcome(itemStatus, List.of()));
                        }
                        if (allowNestedLeaseRenewal && !renewLeaseBeforeCommit(execution, leaseDuration)) {
                            status.setRollbackOnly();
                            return AtomicBatchResult.leaseLostResult();
                        }
                        return AtomicBatchResult.committed(perOrdinal);
                    }

                    Map<Integer, ItemOutcome> perOrdinal = new LinkedHashMap<>();
                    for (int i = 0; i < items.size(); i++) {
                        StoredBulkProposalItem item = items.get(i);
                        try {
                            ItemOutcome outcome = applySingleTarget(context, execution, binding, item, referenceInstant);
                            if (outcome.status() != BulkItemStatus.CONFIRMED
                                    && outcome.status() != BulkItemStatus.UNCHANGED) {
                                status.setRollbackOnly();
                                return AtomicBatchResult.rolledBackAt(items, i, outcome.status(), outcome.diagnostics(), messageResolver);
                            }
                            perOrdinal.put(item.ordinal(), outcome);
                        } catch (Exception failure) {
                            status.setRollbackOnly();
                            var translated = diagnosticTranslator.translate(context, failure);
                            return AtomicBatchResult.rolledBackAt(
                                    items, i, translated.itemStatus(), List.of(translated.message()), messageResolver);
                        }
                    }
                    if (allowNestedLeaseRenewal && !renewLeaseBeforeCommit(execution, leaseDuration)) {
                        status.setRollbackOnly();
                        return AtomicBatchResult.leaseLostResult();
                    }
                    return AtomicBatchResult.committed(perOrdinal);
                } catch (Exception failure) {
                    status.setRollbackOnly();
                    var translated = diagnosticTranslator.translate(context, failure);
                    return AtomicBatchResult.rolledBackBatch(
                            items, translated.itemStatus(), translated.message(), messageResolver);
                }
            });
        } catch (Exception commitOrTxFailure) {
            var translated = diagnosticTranslator.translate(context, commitOrTxFailure);
            batchResult = AtomicBatchResult.rolledBackBatch(
                    items, translated.itemStatus(), translated.message(), messageResolver);
        }

        if (batchResult != null && batchResult.leaseLost()) {
            return executionStore.findExecution(execution.tenantScope(), execution.resourceKey(), execution.executionId())
                    .map(StoredBulkExecution::toPublicExecution)
                    .orElseThrow(() -> BulkExecutionException.conflict(
                            "BULK_LEASE_LOST",
                            messageResolver.resolve(
                                    "praxis.bulk.execution.lease.lost",
                                    "Bulk execution lost active ownership lease.")));
        }

        if (batchResult == null) {
            batchResult = AtomicBatchResult.rolledBackBatch(
                    items,
                    BulkItemStatus.INVALID,
                    new ResourceCommandMessage(
                            ResourceCommandErrorCategory.UNEXPECTED_SANITIZED,
                            "BULK_ATOMIC_FAILED",
                            messageResolver.resolve(
                                    "praxis.bulk.execution.atomic.aborted",
                                    "Atomic transaction aborted unexpectedly."),
                            null,
                            Map.of()),
                    messageResolver
            );
        }

        Instant recordedNow = Instant.now();
        List<StoredBulkExecutionItem> resultRows = new ArrayList<>(items.size());
        long confirmed = 0;
        long unchanged = 0;
        long denied = 0;
        long invalid = 0;
        long conflict = 0;
        long notProcessed = 0;
        long unknown = 0;

        for (StoredBulkProposalItem item : items) {
            ItemOutcome outcome = batchResult.outcomes().get(item.ordinal());
            resultRows.add(new StoredBulkExecutionItem(
                    execution.executionId(),
                    item.ordinal(),
                    item.targetWireId(),
                    item.targetWireIdType(),
                    outcome.status(),
                    intentRedactor.redactFacts(context, item.facts()),
                    intentRedactor.redactDiagnostics(context, outcome.diagnostics()),
                    recordedNow,
                    outcome.createdWireId()
            ));
            switch (outcome.status()) {
                case CONFIRMED -> confirmed++;
                case UNCHANGED -> unchanged++;
                case DENIED -> denied++;
                case INVALID -> invalid++;
                case CONFLICT -> conflict++;
                case NOT_PROCESSED -> notProcessed++;
                case UNKNOWN -> unknown++;
            }
        }

        BulkExecutionTotals totals = new BulkExecutionTotals(
                items.size(), 0, confirmed, unchanged, denied, invalid, conflict, notProcessed, unknown);
        BulkExecutionStatus effectiveStatus;
        List<ResourceCommandMessage> execDiagnostics;
        if (unknown > 0) {
            effectiveStatus = BulkExecutionStatus.RECONCILIATION_REQUIRED;
            execDiagnostics = List.of(new ResourceCommandMessage(
                    ResourceCommandErrorCategory.UNAVAILABLE,
                    "BULK_UNKNOWN_OUTCOMES",
                    messageResolver.resolve(
                            "praxis.bulk.execution.unknown.outcomes",
                            "Execution produced unknown item outcomes; reconciliation required."),
                    null,
                    Map.of()
            ));
        } else {
            effectiveStatus = totals.failures() > 0
                    ? BulkExecutionStatus.COMPLETED_WITH_ERRORS
                    : BulkExecutionStatus.COMPLETED;
            execDiagnostics = intentRedactor.redactDiagnostics(context, batchResult.executionDiagnostics());
        }

        executionStore.appendItemResults(execution.executionId(), resultRows);

        List<ResourceCommandMessage> safeExecDiagnostics =
                intentRedactor.redactDiagnostics(context, execDiagnostics);
        Instant updatedAt = Instant.now();
        if (updatedAt.isBefore(execution.createdAt())) {
            updatedAt = execution.createdAt();
        }
        Instant terminalAt = effectiveStatus.terminal() ? updatedAt : null;
        boolean updated = executionStore.updateExecution(
                execution.executionId(),
                effectiveStatus,
                totals,
                safeExecDiagnostics,
                execution.batchJobExecutionId(),
                null,
                updatedAt,
                terminalAt
        );
        if (!updated) {
            executionStore.syncReconciliationTotals(execution.executionId(), totals, updatedAt);
        }
        var persistedAfterUpdate = executionStore.findExecution(
                execution.tenantScope(), execution.resourceKey(), execution.executionId());
        if (persistedAfterUpdate.isPresent()
                && persistedAfterUpdate.get().status() == BulkExecutionStatus.RECONCILIATION_REQUIRED
                && effectiveStatus != BulkExecutionStatus.RECONCILIATION_REQUIRED) {
            return persistedAfterUpdate.get().toPublicExecution();
        }
        return new BulkExecution(
                execution.executionId().toString(),
                execution.proposalId().toString(),
                execution.operationRef(),
                execution.mode(),
                execution.executionMode(),
                execution.atomicity(),
                effectiveStatus,
                execution.createdAt(),
                updatedAt,
                terminalAt,
                totals,
                safeExecDiagnostics
        );
    }

    private boolean renewLeaseBeforeCommit(StoredBulkExecution execution, Duration leaseDuration) {
        Instant preCommitNow = Instant.now();
        return executionStore.renewLease(
                execution.executionId(),
                execution.ownerInstanceId(),
                preCommitNow.plus(leaseDuration),
                preCommitNow
        );
    }

    private <ID, F> ItemOutcome applySingleTarget(
            BulkOperationContext context,
            StoredBulkExecution execution,
            BulkResourceBinding<ID, F> binding,
            StoredBulkProposalItem item,
            Instant referenceInstant
    ) {
        if (execution.mode() == BulkMode.BULK_CREATE) {
            BulkDomainCreateAdapter<ID> createAdapter = binding.createAdapter();
            if (createAdapter == null) {
                throw BulkExecutionException.unavailable(
                        "No BulkDomainCreateAdapter bound for resourceKey: " + execution.resourceKey());
            }
            ID createdId = createAdapter.create(
                    item.plan(),
                    ResourceMutationContext.bulkConfirmation(BulkMode.BULK_CREATE, referenceInstant)
            );
            String createdWireId = encodeCreatedWireId(binding.identityCodec(), createdId);
            return new ItemOutcome(BulkItemStatus.CONFIRMED, List.of(), createdWireId);
        }

        ID domainId = decodeDomainId(binding.identityCodec(), item.wireIdentity());
        if (!authorizationGuard.isTargetAllowed(context, domainId)) {
            return new ItemOutcome(
                    BulkItemStatus.DENIED,
                    List.of(new ResourceCommandMessage(
                            ResourceCommandErrorCategory.PERMISSION,
                            "BULK_TARGET_UNAVAILABLE",
                            messageResolver.resolve(
                                    "praxis.bulk.error.target.unauthorized",
                                    "Target is not authorized for this operation."),
                            null,
                            Map.of()))
            );
        }

        if (execution.mode() == BulkMode.DOMAIN_COMMAND) {
            BulkDomainCommandAdapter<ID> command = binding.commandAdapters().get(execution.operationId());
            if (command == null) {
                throw BulkExecutionException.unavailable(
                        "No domain command adapter bound for operation: " + execution.operationId());
            }
            command.execute(domainId, item.observedVersion(), item.plan());
        } else {
            binding.domainAdapter().update(
                    domainId,
                    item.observedVersion(),
                    item.plan(),
                    ResourceMutationContext.bulkConfirmation(execution.mode(), referenceInstant)
            );
        }

        return new ItemOutcome(BulkItemStatus.CONFIRMED, List.of());
    }

    @SuppressWarnings("unchecked")
    private static <WI, ID> String encodeCreatedWireId(BulkIdentityCodec<WI, ID> codec, ID createdId) {
        if (createdId == null) {
            return null;
        }
        Object wire = codec.encode(createdId);
        String serialized = WireIdType.serializeWire(wire);
        if (serialized.length() > 255) {
            throw new IllegalArgumentException("Created identity exceeds maximum wire length of 255 characters.");
        }
        return serialized;
    }

    @SuppressWarnings("unchecked")
    private static <WI, ID> ID decodeDomainId(BulkIdentityCodec<WI, ID> codec, Object wireIdentity) {
        return codec.decode((WI) wireIdentity);
    }

    private int unitDeadlineSeconds(String operationId) {
        return BulkLimitsResolver.unitDeadlineSeconds(properties, operationId);
    }

    private record ItemOutcome(
            BulkItemStatus status,
            List<ResourceCommandMessage> diagnostics,
            String createdWireId
    ) {
        ItemOutcome(BulkItemStatus status, List<ResourceCommandMessage> diagnostics) {
            this(status, diagnostics, null);
        }
    }

    private record AtomicBatchResult(
            boolean leaseLost,
            Map<Integer, ItemOutcome> outcomes,
            List<ResourceCommandMessage> executionDiagnostics
    ) {
        static AtomicBatchResult leaseLostResult() {
            return new AtomicBatchResult(true, Map.of(), List.of());
        }

        static AtomicBatchResult committed(Map<Integer, ItemOutcome> outcomes) {
            return new AtomicBatchResult(false, outcomes, List.of());
        }

        static AtomicBatchResult rolledBackAt(
                List<StoredBulkProposalItem> items,
                int failedIndex,
                BulkItemStatus failureStatus,
                List<ResourceCommandMessage> failureDiagnostics,
                BulkMessageResolver messageResolver
        ) {
            BulkItemStatus effectiveStatus = (failureStatus == BulkItemStatus.CONFIRMED
                    || failureStatus == BulkItemStatus.UNCHANGED
                    || failureStatus == BulkItemStatus.NOT_PROCESSED)
                    ? BulkItemStatus.INVALID
                    : failureStatus;
            List<ResourceCommandMessage> nonEmptyDiagnostics =
                    (failureDiagnostics == null || failureDiagnostics.isEmpty())
                            ? List.of(new ResourceCommandMessage(
                            ResourceCommandErrorCategory.VALIDATION,
                            "BULK_ATOMIC_FAILED",
                            messageResolver.resolve(
                                    "praxis.bulk.execution.atomic.failed",
                                    "Atomic operation failed and was rolled back."),
                            null,
                            Map.of()))
                            : failureDiagnostics;
            ResourceCommandMessage rollbackMsg = new ResourceCommandMessage(
                    ResourceCommandErrorCategory.CONFLICT_DEPENDENCY,
                    "BULK_ATOMIC_ROLLED_BACK",
                    messageResolver.resolve(
                            "praxis.bulk.execution.atomic.rolled.back",
                            "Transaction rolled back because another target in the atomic batch failed."),
                    null,
                    Map.of()
            );
            Map<Integer, ItemOutcome> map = new LinkedHashMap<>();
            for (int i = 0; i < items.size(); i++) {
                StoredBulkProposalItem item = items.get(i);
                if (i == failedIndex) {
                    map.put(item.ordinal(), new ItemOutcome(effectiveStatus, nonEmptyDiagnostics));
                } else {
                    map.put(item.ordinal(), new ItemOutcome(BulkItemStatus.NOT_PROCESSED, List.of(rollbackMsg)));
                }
            }
            return new AtomicBatchResult(false, map, List.of());
        }

        static AtomicBatchResult rolledBackBatch(
                List<StoredBulkProposalItem> items,
                BulkItemStatus failureStatus,
                ResourceCommandMessage failureMessage,
                BulkMessageResolver messageResolver
        ) {
            ResourceCommandMessage safeFailure = failureMessage != null
                    ? failureMessage
                    : new ResourceCommandMessage(
                    ResourceCommandErrorCategory.UNEXPECTED_SANITIZED,
                    "BULK_ATOMIC_FAILED",
                    messageResolver.resolve(
                            "praxis.bulk.execution.atomic.aborted",
                            "Atomic transaction aborted unexpectedly."),
                    null,
                    Map.of());
            boolean unknown = failureStatus == BulkItemStatus.UNKNOWN;
            BulkItemStatus perItemStatus = unknown ? BulkItemStatus.UNKNOWN : BulkItemStatus.NOT_PROCESSED;
            ResourceCommandMessage perItemMessage = unknown
                    ? safeFailure
                    : new ResourceCommandMessage(
                    ResourceCommandErrorCategory.CONFLICT_DEPENDENCY,
                    "BULK_ATOMIC_ROLLED_BACK",
                    messageResolver.resolve(
                            "praxis.bulk.execution.atomic.batch.rolled.back",
                            "Transaction rolled back because the atomic batch failed."),
                    null,
                    Map.of());
            Map<Integer, ItemOutcome> map = new LinkedHashMap<>();
            for (StoredBulkProposalItem item : items) {
                map.put(item.ordinal(), new ItemOutcome(perItemStatus, List.of(perItemMessage)));
            }
            return new AtomicBatchResult(false, map, List.of(safeFailure));
        }
    }
}
