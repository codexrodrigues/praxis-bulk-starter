package org.praxisplatform.bulk.engine;

import java.time.Instant;
import java.util.Objects;
import java.util.function.IntSupplier;
import org.praxisplatform.bulk.autoconfig.PraxisBulkProperties;
import org.praxisplatform.bulk.spi.BulkExecutionStore;
import org.praxisplatform.bulk.spi.BulkProposalStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Maintenance operations for retention purging and stale lease reconciliation. */
public class BulkMaintenanceService {

    private static final int MAX_BATCHES_PER_CYCLE = 10;
    private static final Logger log = LoggerFactory.getLogger(BulkMaintenanceService.class);

    private final BulkProposalStore proposalStore;
    private final BulkExecutionStore executionStore;
    private final PraxisBulkProperties properties;

    public BulkMaintenanceService(
            BulkProposalStore proposalStore,
            BulkExecutionStore executionStore,
            PraxisBulkProperties properties
    ) {
        this.proposalStore = Objects.requireNonNull(proposalStore, "proposalStore");
        this.executionStore = Objects.requireNonNull(executionStore, "executionStore");
        this.properties = Objects.requireNonNull(properties, "properties");
    }

    public int purgeExpiredProposals() {
        Instant now = Instant.now();
        Instant unconsumedCutoff = now;
        Instant consumedCutoff = now.minus(properties.getProposalRetention());
        int purged = proposalStore.purgeExpiredProposals(unconsumedCutoff, consumedCutoff, properties.getMaintenanceBatchSize());
        if (purged > 0) {
            log.debug("Purged {} expired bulk proposals", purged);
        }
        return purged;
    }

    public int purgeTerminatedExecutions() {
        Instant cutoff = Instant.now().minus(properties.getExecutionRetention());
        int purged = executionStore.purgeTerminated(cutoff, properties.getMaintenanceBatchSize());
        if (purged > 0) {
            log.debug("Purged {} terminated bulk executions", purged);
        }
        return purged;
    }

    public int reconcileExpiredLeases() {
        Instant now = Instant.now();
        int reconciled = executionStore.reconcileExpiredLeases(now, now, properties.getMaintenanceBatchSize());
        if (reconciled > 0) {
            log.warn("Marked {} bulk executions with expired leases as RECONCILIATION_REQUIRED", reconciled);
        }
        return reconciled;
    }

    public int purgeStaleReconciliations() {
        Instant cutoff = Instant.now().minus(properties.getReconciliationRetention());
        int purged = executionStore.purgeStaleReconciliations(cutoff, properties.getMaintenanceBatchSize());
        if (purged > 0) {
            log.debug("Purged {} stale RECONCILIATION_REQUIRED bulk executions", purged);
        }
        return purged;
    }

    /** Executes lease reconciliation followed by expired proposal, execution and stale reconciliation purging. */
    public MaintenanceSummary runMaintenanceCycle() {
        int batchSize = properties.getMaintenanceBatchSize();
        int reconciled = drainStage("lease reconciliation", this::reconcileExpiredLeases, batchSize);
        int purgedProposals = drainStage("proposal purge", this::purgeExpiredProposals, batchSize);
        int purgedExecutions = drainStage("execution purge", this::purgeTerminatedExecutions, batchSize);
        int purgedReconciliations = drainStage("stale reconciliation purge", this::purgeStaleReconciliations, batchSize);
        return new MaintenanceSummary(reconciled, purgedProposals, purgedExecutions, purgedReconciliations);
    }

    private int drainStage(String stageName, IntSupplier step, int batchSize) {
        int total = 0;
        for (int batch = 0; batch < MAX_BATCHES_PER_CYCLE; batch++) {
            try {
                int processed = step.getAsInt();
                total += processed;
                if (processed < batchSize) {
                    break;
                }
            } catch (RuntimeException ex) {
                log.warn("Bulk {} failed during maintenance cycle: {}", stageName, ex.getMessage());
                break;
            }
        }
        return total;
    }

    public record MaintenanceSummary(
            int reconciledLeases,
            int purgedProposals,
            int purgedExecutions,
            int purgedReconciliations
    ) {
        public MaintenanceSummary(int reconciledLeases, int purgedProposals, int purgedExecutions) {
            this(reconciledLeases, purgedProposals, purgedExecutions, 0);
        }
    }
}
