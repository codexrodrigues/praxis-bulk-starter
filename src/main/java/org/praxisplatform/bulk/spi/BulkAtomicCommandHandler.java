package org.praxisplatform.bulk.spi;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.Map;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.uischema.bulk.BulkItemStatus;

/**
 * Optional cross-item handler for {@code ATOMIC} domain commands that validate or apply all
 * targets together inside a single host transaction (for example legal-document batch approval).
 */
@FunctionalInterface
public interface BulkAtomicCommandHandler<ID> {

    record TargetInput<ID>(int ordinal, ID domainId, String observedVersion, JsonNode plan) {}

    /**
     * Executes all admitted items inside one active host transaction and returns the outcome
     * status per ordinal (typically {@link BulkItemStatus#CONFIRMED} or {@link BulkItemStatus#UNCHANGED}).
     * Throwing any exception rolls back the entire transaction cleanly.
     */
    Map<Integer, BulkItemStatus> executeAtomic(
            BulkOperationContext context,
            List<TargetInput<ID>> targets
    );
}
