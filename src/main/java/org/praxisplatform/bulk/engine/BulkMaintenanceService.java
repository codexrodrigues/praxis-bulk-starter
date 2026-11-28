package org.praxisplatform.bulk.engine;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import org.praxisplatform.bulk.spi.BulkExecutionStore;
import org.praxisplatform.bulk.spi.BulkProposalStore;
import org.praxisplatform.bulk.autoconfig.PraxisBulkProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Maintenance operations for retention purging and stale lease reconciliation. */
public class BulkMaintenanceService {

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

    /** Executes lease reconciliation followed by expired proposal and execution purging. */
    public MaintenanceSummary runMaintenanceCycle() {
        int reconciled = 0;
        int purgedProposals = 0;
        int purgedExecutions = 0;
        try {
            reconciled = reconcileExpiredLeases();
        } catch (RuntimeException ex) {
            log.warn("Bulk lease reconciliation failed during maintenance cycle: {}", ex.getMessage());
        }
        try {
            purgedProposals = purgeExpiredProposals();
        } catch (RuntimeException ex) {
            log.warn("Bulk proposal purge failed during maintenance cycle: {}", ex.getMessage());
        }
        try {
            purgedExecutions = purgeTerminatedExecutions();
        } catch (RuntimeException ex) {
            log.warn("Bulk execution purge failed during maintenance cycle: {}", ex.getMessage());
        }
        return new MaintenanceSummary(reconciled, purgedProposals, purgedExecutions);
    }

    public record MaintenanceSummary(int reconciledLeases, int purgedProposals, int purgedExecutions) {}
}
