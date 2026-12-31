package org.praxisplatform.bulk.web;

import io.swagger.v3.oas.annotations.Operation;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.annotation.BulkOperation;
import org.praxisplatform.uischema.bulk.BulkApprovalPolicy;
import org.praxisplatform.uischema.bulk.BulkConfirmationRequest;
import org.praxisplatform.uischema.bulk.BulkCreateEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposal;
import org.praxisplatform.uischema.bulk.BulkResourceOperation;
import org.praxisplatform.uischema.filter.dto.GenericFilterDTO;
import org.praxisplatform.uischema.rest.response.RestApiResponse;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;

/**
 * Structural opt-in subclass of {@link AbstractBulkDuplicateDraftResourceController} exposing the
 * two-phase {@code BULK_CREATE} endpoints ({@code POST /bulk/create/evaluation} and
 * {@code POST /bulk/create}). Controllers extending
 * {@link AbstractBulkDuplicateDraftResourceController} directly do not expose these endpoints.
 *
 * <p>Concrete subclasses that override {@link #confirmBulkCreate} to customize
 * {@link BulkOperation} (for example, to set {@code approvalPolicy = BulkApprovalPolicy.FOUR_EYES})
 * must declare an explicit {@code evaluationOperationId = "<resourceKey>.bulk.create.evaluate"}.
 */
public abstract class AbstractBulkCreateDuplicateDraftResourceController<R, ID, F extends GenericFilterDTO, C, U, D>
        extends AbstractBulkDuplicateDraftResourceController<R, ID, F, C, U, D> {

    @PostMapping("/bulk/create/evaluation")
    @BulkResourceOperation(BulkResourceOperation.Role.CREATE_EVALUATION)
    @Operation(summary = "Evaluate bulk creation payloads without persisting resources")
    public ResponseEntity<RestApiResponse<BulkProposal>> evaluateBulkCreate(
            @RequestBody BulkCreateEvaluationRequest<C> request
    ) {
        return evaluateBulkCreateInternal(request);
    }

    @PostMapping("/bulk/create")
    @BulkResourceOperation(BulkResourceOperation.Role.CREATE_CONFIRMATION)
    @BulkOperation(
            mode = BulkMode.BULK_CREATE,
            evaluationOperationId = "",
            atomicity = ActionCollectionAtomicity.PER_ITEM,
            approvalPolicy = BulkApprovalPolicy.SINGLE_OWNER
    )
    @Operation(summary = "Confirm a retained bulk creation proposal")
    public ResponseEntity<RestApiResponse<BulkExecution>> confirmBulkCreate(
            @RequestBody BulkConfirmationRequest request,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey
    ) {
        return confirmBulkCreateInternal(request, idempotencyKey);
    }
}
