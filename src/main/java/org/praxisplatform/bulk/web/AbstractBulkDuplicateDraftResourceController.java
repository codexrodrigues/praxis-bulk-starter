package org.praxisplatform.bulk.web;

import io.swagger.v3.oas.annotations.Operation;
import java.util.UUID;
import org.praxisplatform.bulk.api.BulkOperationEngine;
import org.praxisplatform.bulk.autoconfig.PraxisBulkProperties;
import org.praxisplatform.bulk.spi.BulkTenantScopeResolver;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.action.ActionDefinitionRegistry;
import org.praxisplatform.uischema.annotation.BulkOperation;
import org.praxisplatform.uischema.bulk.BulkCommandEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkConfirmationRequest;
import org.praxisplatform.uischema.bulk.BulkCreateEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkItemEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkItemResult;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposal;
import org.praxisplatform.uischema.bulk.BulkProposalItemResult;
import org.praxisplatform.uischema.bulk.BulkResourceController;
import org.praxisplatform.uischema.bulk.BulkResourceOperation;
import org.praxisplatform.uischema.bulk.BulkUniformEvaluationRequest;
import org.praxisplatform.uischema.controller.base.AbstractDuplicateDraftResourceController;
import org.praxisplatform.uischema.dto.CursorPage;
import org.praxisplatform.uischema.filter.dto.GenericFilterDTO;
import org.praxisplatform.uischema.openapi.CanonicalOperationResolver;
import org.praxisplatform.uischema.openapi.OpenApiDocumentService;
import org.praxisplatform.uischema.rest.response.RestApiResponse;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;

/**
 * Spring-native bulk controller base that also includes {@code /{id}/duplicate-draft} from
 * {@link AbstractDuplicateDraftResourceController} via shared {@link BulkControllerSupport}.
 */
public abstract class AbstractBulkDuplicateDraftResourceController<R, ID, F extends GenericFilterDTO, C, U, D>
        extends AbstractDuplicateDraftResourceController<R, ID, F, C, U, D>
        implements BulkResourceController {

    @Autowired
    private BulkOperationEngine bulkOperationEngine;

    @Autowired(required = false)
    private CanonicalOperationResolver bulkOperations;

    @Autowired(required = false)
    private OpenApiDocumentService bulkOpenApiDocuments;

    @Autowired(required = false)
    private ActionDefinitionRegistry bulkActions;

    @Autowired(required = false)
    private BulkTenantScopeResolver bulkTenantScopeResolver;

    @Autowired(required = false)
    private PraxisBulkProperties bulkProperties;

    @PostMapping("/bulk/update/evaluation")
    @BulkResourceOperation(BulkResourceOperation.Role.UNIFORM_EVALUATION)
    @Operation(summary = "Evaluate uniform bulk changes without updating resources")
    public ResponseEntity<RestApiResponse<BulkProposal>> evaluateBulkUpdate(
            @RequestBody BulkUniformEvaluationRequest<?, F> request
    ) {
        return toResponse(BulkControllerSupport.evaluateUniform(
                this, bulkOperationEngine, bulkOperations, bulkOpenApiDocuments,
                bulkTenantScopeResolver, bulkProperties, request));
    }

    @PostMapping("/bulk/update")
    @BulkResourceOperation(BulkResourceOperation.Role.UNIFORM_CONFIRMATION)
    @BulkOperation(
            mode = BulkMode.UNIFORM_UPDATE,
            evaluationOperationId = "",
            atomicity = ActionCollectionAtomicity.PER_ITEM
    )
    @Operation(summary = "Confirm a retained uniform bulk proposal")
    public ResponseEntity<RestApiResponse<BulkExecution>> confirmBulkUpdate(
            @RequestBody BulkConfirmationRequest request,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey
    ) {
        return toResponse(BulkControllerSupport.confirmUniform(
                this, bulkOperationEngine, bulkOperations, bulkOpenApiDocuments,
                bulkTenantScopeResolver, bulkProperties, request, idempotencyKey));
    }

    @PostMapping("/bulk/update-items/evaluation")
    @BulkResourceOperation(BulkResourceOperation.Role.ITEM_EVALUATION)
    @Operation(summary = "Evaluate distinct changes for each selected resource")
    public ResponseEntity<RestApiResponse<BulkProposal>> evaluateBulkUpdateItems(
            @RequestBody BulkItemEvaluationRequest<?> request
    ) {
        return toResponse(BulkControllerSupport.evaluateItems(
                this, bulkOperationEngine, bulkOperations, bulkOpenApiDocuments,
                bulkTenantScopeResolver, bulkProperties, request));
    }

    @PostMapping("/bulk/update-items")
    @BulkResourceOperation(BulkResourceOperation.Role.ITEM_CONFIRMATION)
    @BulkOperation(
            mode = BulkMode.PER_ITEM_UPDATE,
            evaluationOperationId = "",
            atomicity = ActionCollectionAtomicity.PER_ITEM
    )
    @Operation(summary = "Confirm a retained per-item bulk proposal")
    public ResponseEntity<RestApiResponse<BulkExecution>> confirmBulkUpdateItems(
            @RequestBody BulkConfirmationRequest request,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey
    ) {
        return toResponse(BulkControllerSupport.confirmItems(
                this, bulkOperationEngine, bulkOperations, bulkOpenApiDocuments,
                bulkTenantScopeResolver, bulkProperties, request, idempotencyKey));
    }

    @GetMapping("/bulk/proposals/{proposalId}")
    @BulkResourceOperation(BulkResourceOperation.Role.PROPOSAL)
    @Operation(summary = "Read an authorized public bulk proposal")
    public ResponseEntity<RestApiResponse<BulkProposal>> bulkProposal(@PathVariable UUID proposalId) {
        return toResponse(BulkControllerSupport.getProposal(
                this, bulkOperationEngine, bulkOperations, bulkOpenApiDocuments, bulkProperties, proposalId));
    }

    @GetMapping("/bulk/proposals/{proposalId}/results")
    @BulkResourceOperation(BulkResourceOperation.Role.PROPOSAL_RESULTS)
    @Operation(summary = "Read authorized bulk evaluation results")
    public ResponseEntity<RestApiResponse<CursorPage<BulkProposalItemResult<Object>>>> bulkProposalResults(
            @PathVariable UUID proposalId,
            @RequestParam(required = false) Integer size,
            @RequestParam(required = false) String after
    ) {
        return toResponse(BulkControllerSupport.getProposalResults(
                this, bulkOperationEngine, bulkOperations, bulkOpenApiDocuments,
                bulkProperties, proposalId, size, after));
    }

    @GetMapping("/bulk/executions/{executionId}")
    @BulkResourceOperation(BulkResourceOperation.Role.EXECUTION)
    @Operation(summary = "Read an authorized bulk execution")
    public ResponseEntity<RestApiResponse<BulkExecution>> bulkExecution(@PathVariable UUID executionId) {
        return toResponse(BulkControllerSupport.getExecution(
                this, bulkOperationEngine, bulkOperations, bulkOpenApiDocuments, bulkProperties, executionId));
    }

    @GetMapping("/bulk/executions/{executionId}/results")
    @BulkResourceOperation(BulkResourceOperation.Role.EXECUTION_RESULTS)
    @Operation(summary = "Read authorized durable item receipts")
    public ResponseEntity<RestApiResponse<CursorPage<BulkItemResult<Object>>>> bulkExecutionResults(
            @PathVariable UUID executionId,
            @RequestParam(required = false) Integer size,
            @RequestParam(required = false) String after
    ) {
        return toResponse(BulkControllerSupport.getExecutionResults(
                this, bulkOperationEngine, bulkOperations, bulkOpenApiDocuments,
                bulkProperties, executionId, size, after));
    }

    @PostMapping("/bulk/executions/{executionId}/cancel")
    @BulkResourceOperation(BulkResourceOperation.Role.CANCEL)
    @Operation(summary = "Request cancellation of a bulk execution")
    public ResponseEntity<RestApiResponse<BulkExecution>> cancelBulkExecution(@PathVariable UUID executionId) {
        return toResponse(BulkControllerSupport.cancelExecution(
                this, bulkOperationEngine, bulkOperations, bulkOpenApiDocuments, bulkProperties, executionId));
    }

    protected final <P> ResponseEntity<RestApiResponse<BulkProposal>> evaluateBulkDomainCommand(
            String actionId,
            BulkCommandEvaluationRequest<P, ?, F> request
    ) {
        return toResponse(BulkControllerSupport.evaluateDomainCommand(
                this, bulkOperationEngine, bulkOperations, bulkOpenApiDocuments, bulkActions,
                bulkTenantScopeResolver, bulkProperties, actionId, request));
    }

    protected final ResponseEntity<RestApiResponse<BulkExecution>> confirmBulkDomainCommand(
            String actionId,
            BulkConfirmationRequest request,
            String idempotencyKey
    ) {
        return toResponse(BulkControllerSupport.confirmDomainCommand(
                this, bulkOperationEngine, bulkOperations, bulkOpenApiDocuments, bulkActions,
                bulkTenantScopeResolver, bulkProperties, actionId, request, idempotencyKey));
    }

    final ResponseEntity<RestApiResponse<BulkProposal>> evaluateBulkCreateInternal(
            BulkCreateEvaluationRequest<C> request
    ) {
        return toResponse(BulkControllerSupport.evaluateCreate(
                this, bulkOperationEngine, bulkOperations, bulkOpenApiDocuments,
                bulkTenantScopeResolver, bulkProperties, request));
    }

    final ResponseEntity<RestApiResponse<BulkExecution>> confirmBulkCreateInternal(
            BulkConfirmationRequest request,
            String idempotencyKey
    ) {
        return toResponse(BulkControllerSupport.confirmCreate(
                this, bulkOperationEngine, bulkOperations, bulkOpenApiDocuments,
                bulkTenantScopeResolver, bulkProperties, request, idempotencyKey));
    }

    private <T> ResponseEntity<RestApiResponse<T>> toResponse(BulkControllerSupport.PayloadAndLinks<T> data) {
        return successEnvelope(ResponseEntity.ok(), data.payload(), data.links());
    }
}
