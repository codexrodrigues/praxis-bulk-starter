package org.praxisplatform.bulk.spi;

import java.util.Optional;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.bulk.model.StoredBulkExecution;
import org.praxisplatform.bulk.model.StoredBulkProposal;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;

/**
 * Execution backend SPI supporting synchronous Spring transactions ({@code SYNC}) and future
 * asynchronous engines such as Spring Batch ({@code ASYNC}).
 */
public interface BulkExecutor {

    boolean supports(BulkExecutionMode executionMode);

    <ID, F> BulkExecution execute(
            BulkOperationContext context,
            BulkResourceBinding<ID, F> binding,
            StoredBulkProposal proposal,
            StoredBulkExecution reservedExecution
    );

    default Optional<BulkExecution> requestCancel(StoredBulkExecution execution) {
        return Optional.empty();
    }
}
