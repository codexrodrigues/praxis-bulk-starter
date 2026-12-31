package org.praxisplatform.bulk.api;

import java.util.UUID;
import org.praxisplatform.uischema.bulk.BulkCommandEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkConfirmationRequest;
import org.praxisplatform.uischema.bulk.BulkCreateEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkItemEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkItemResult;
import org.praxisplatform.uischema.bulk.BulkProposal;
import org.praxisplatform.uischema.bulk.BulkProposalItemResult;
import org.praxisplatform.uischema.bulk.BulkUniformEvaluationRequest;
import org.praxisplatform.uischema.dto.CursorPage;

/**
 * Primary facade orchestrating the governed two-phase bulk protocol (Evaluate -> Confirm -> Read).
 */
public interface BulkOperationEngine {

    <F> BulkProposal evaluateUniform(
            BulkOperationContext context,
            BulkUniformEvaluationRequest<?, F> request
    );

    BulkProposal evaluateItems(
            BulkOperationContext context,
            BulkItemEvaluationRequest<?> request
    );

    <P, F> BulkProposal evaluateDomainCommand(
            BulkOperationContext context,
            BulkCommandEvaluationRequest<P, ?, F> request
    );

    default BulkProposal evaluateCreate(
            BulkOperationContext context,
            BulkCreateEvaluationRequest<?> request
    ) {
        throw BulkExecutionException.unavailable("BULK_CREATE is not supported by this BulkOperationEngine.");
    }

    BulkExecution confirm(
            BulkOperationContext context,
            BulkConfirmationRequest request,
            String idempotencyKey
    );

    BulkProposal getProposal(String resourceKey, UUID proposalId);

    CursorPage<BulkProposalItemResult<Object>> getProposalResults(
            String resourceKey,
            UUID proposalId,
            int size,
            String afterCursor
    );

    BulkExecution getExecution(String resourceKey, UUID executionId);

    CursorPage<BulkItemResult<Object>> getExecutionResults(
            String resourceKey,
            UUID executionId,
            int size,
            String afterCursor
    );

    BulkExecution cancelExecution(String resourceKey, UUID executionId);
}
