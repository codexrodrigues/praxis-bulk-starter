package org.praxisplatform.bulk.web;

import io.swagger.v3.oas.annotations.Operation;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.bulk.api.BulkOperationEngine;
import org.praxisplatform.bulk.autoconfig.PraxisBulkProperties;
import org.praxisplatform.bulk.spi.BulkTenantScopeResolver;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.action.ActionDefinitionRegistry;
import org.praxisplatform.uischema.action.ActionScope;
import org.praxisplatform.uischema.annotation.ApiGroup;
import org.praxisplatform.uischema.annotation.ApiResource;
import org.praxisplatform.uischema.annotation.BulkOperation;
import org.praxisplatform.uischema.bulk.BulkCommandEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkConfirmationRequest;
import org.praxisplatform.uischema.bulk.BulkControllerOperationIds;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkItemEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkItemResult;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposal;
import org.praxisplatform.uischema.bulk.BulkProposalItemResult;
import org.praxisplatform.uischema.bulk.BulkResourceController;
import org.praxisplatform.uischema.bulk.BulkResourceOperation;
import org.praxisplatform.uischema.bulk.BulkResourceOperations;
import org.praxisplatform.uischema.bulk.BulkUniformEvaluationRequest;
import org.praxisplatform.uischema.controller.base.AbstractResourceController;
import org.praxisplatform.uischema.dto.CursorPage;
import org.praxisplatform.uischema.filter.dto.GenericFilterDTO;
import org.praxisplatform.uischema.openapi.BatchCanonicalOperationResolver;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;
import org.praxisplatform.uischema.openapi.CanonicalOperationResolver;
import org.praxisplatform.uischema.rest.response.RestApiResponse;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.hateoas.Link;
import org.springframework.hateoas.Links;
import org.springframework.http.ResponseEntity;
import org.springframework.util.ClassUtils;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

/**
 * Lightweight Spring-native bulk controller base exposing the nine canonical two-phase bulk
 * endpoints directly over {@link BulkOperationEngine}, with zero {@code BulkOperationLifecycle}
 * or database CAS publication dependency.
 */
public abstract class AbstractBulkResourceController<R, ID, F extends GenericFilterDTO, C, U>
        extends AbstractResourceController<R, ID, F, C, U>
        implements BulkResourceController {

    @Autowired
    private BulkOperationEngine bulkOperationEngine;

    @Autowired(required = false)
    private CanonicalOperationResolver bulkOperations;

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
        BulkOperationContext context = updateContext(false, BulkMode.UNIFORM_UPDATE);
        return proposalResponse(bulkOperationEngine.evaluateUniform(context, request));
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
            @RequestHeader("Idempotency-Key") String idempotencyKey
    ) {
        BulkOperationContext context = updateContext(false, BulkMode.UNIFORM_UPDATE);
        return executionResponse(bulkOperationEngine.confirm(context, request, idempotencyKey));
    }

    @PostMapping("/bulk/update-items/evaluation")
    @BulkResourceOperation(BulkResourceOperation.Role.ITEM_EVALUATION)
    @Operation(summary = "Evaluate distinct changes for each selected resource")
    public ResponseEntity<RestApiResponse<BulkProposal>> evaluateBulkUpdateItems(
            @RequestBody BulkItemEvaluationRequest<?> request
    ) {
        BulkOperationContext context = updateContext(true, BulkMode.PER_ITEM_UPDATE);
        return proposalResponse(bulkOperationEngine.evaluateItems(context, request));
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
            @RequestHeader("Idempotency-Key") String idempotencyKey
    ) {
        BulkOperationContext context = updateContext(true, BulkMode.PER_ITEM_UPDATE);
        return executionResponse(bulkOperationEngine.confirm(context, request, idempotencyKey));
    }

    @GetMapping("/bulk/proposals/{proposalId}")
    @BulkResourceOperation(BulkResourceOperation.Role.PROPOSAL)
    @Operation(summary = "Read an authorized public bulk proposal")
    public ResponseEntity<RestApiResponse<BulkProposal>> bulkProposal(@PathVariable UUID proposalId) {
        return proposalResponse(bulkOperationEngine.getProposal(bulkResourceKey(), proposalId));
    }

    @GetMapping("/bulk/proposals/{proposalId}/results")
    @BulkResourceOperation(BulkResourceOperation.Role.PROPOSAL_RESULTS)
    @Operation(summary = "Read authorized bulk evaluation results")
    public ResponseEntity<RestApiResponse<CursorPage<BulkProposalItemResult<Object>>>> bulkProposalResults(
            @PathVariable UUID proposalId,
            @RequestParam(defaultValue = "50") int size,
            @RequestParam(required = false) String after
    ) {
        return resultsResponse(
                bulkOperationEngine.getProposalResults(bulkResourceKey(), proposalId, size, after),
                lifecycleOperationId(BulkResourceOperation.Role.PROPOSAL_RESULTS),
                Map.of("proposalId", proposalId),
                after
        );
    }

    @GetMapping("/bulk/executions/{executionId}")
    @BulkResourceOperation(BulkResourceOperation.Role.EXECUTION)
    @Operation(summary = "Read an authorized bulk execution")
    public ResponseEntity<RestApiResponse<BulkExecution>> bulkExecution(@PathVariable UUID executionId) {
        return executionResponse(bulkOperationEngine.getExecution(bulkResourceKey(), executionId));
    }

    @GetMapping("/bulk/executions/{executionId}/results")
    @BulkResourceOperation(BulkResourceOperation.Role.EXECUTION_RESULTS)
    @Operation(summary = "Read authorized durable item receipts")
    public ResponseEntity<RestApiResponse<CursorPage<BulkItemResult<Object>>>> bulkExecutionResults(
            @PathVariable UUID executionId,
            @RequestParam(defaultValue = "50") int size,
            @RequestParam(required = false) String after
    ) {
        return resultsResponse(
                bulkOperationEngine.getExecutionResults(bulkResourceKey(), executionId, size, after),
                lifecycleOperationId(BulkResourceOperation.Role.EXECUTION_RESULTS),
                Map.of("executionId", executionId),
                after
        );
    }

    @PostMapping("/bulk/executions/{executionId}/cancel")
    @BulkResourceOperation(BulkResourceOperation.Role.CANCEL)
    @Operation(summary = "Request cancellation of a bulk execution")
    public ResponseEntity<RestApiResponse<BulkExecution>> cancelBulkExecution(@PathVariable UUID executionId) {
        return executionResponse(bulkOperationEngine.cancelExecution(bulkResourceKey(), executionId));
    }

    protected final <P> ResponseEntity<RestApiResponse<BulkProposal>> evaluateBulkDomainCommand(
            String actionId,
            BulkCommandEvaluationRequest<P, ?, F> request
    ) {
        BulkOperationContext context = commandContext(actionId);
        return proposalResponse(bulkOperationEngine.evaluateDomainCommand(context, request));
    }

    protected final ResponseEntity<RestApiResponse<BulkExecution>> confirmBulkDomainCommand(
            String actionId,
            BulkConfirmationRequest request,
            String idempotencyKey
    ) {
        BulkOperationContext context = commandContext(actionId);
        return executionResponse(bulkOperationEngine.confirm(context, request, idempotencyKey));
    }

    private BulkOperationContext updateContext(boolean items, BulkMode mode) {
        Class<?> controllerClass = ClassUtils.getUserClass(this);
        String resourceKey = bulkResourceKey();
        String operationId = BulkControllerOperationIds.updateConfirmationId(controllerClass, items);
        ActionCollectionAtomicity atomicity = resolveMethodAtomicity(
                controllerClass,
                items ? BulkResourceOperation.Role.ITEM_CONFIRMATION : BulkResourceOperation.Role.UNIFORM_CONFIRMATION
        );
        CanonicalOperationRef ref = resolveOperationRef(operationId, items ? "/bulk/update-items" : "/bulk/update");
        int maxTargets = atomicity == ActionCollectionAtomicity.ATOMIC ? atomicLimit() : defaultLimit();
        return new BulkOperationContext(
                resourceKey,
                operationId,
                ref,
                mode,
                atomicity,
                maxTargets,
                currentTenantScope(),
                currentActor(),
                currentCorrelationId()
        );
    }

    private BulkOperationContext commandContext(String actionId) {
        if (bulkActions == null) {
            throw new IllegalStateException("ActionDefinitionRegistry is required for bulk domain commands.");
        }
        String resourceKey = bulkResourceKey();
        var matches = bulkActions.findByResourceKey(resourceKey).stream()
                .filter(action -> action.id().equals(actionId) && action.scope() == ActionScope.COLLECTION)
                .toList();
        if (matches.size() != 1 || matches.getFirst().operation() == null) {
            throw new IllegalStateException("Bulk command must identify one declared collection action: " + actionId);
        }
        var action = matches.getFirst();
        String operationId = action.operation().operationId();
        ActionCollectionAtomicity atomicity = resolveCommandAtomicity(action);
        int maxTargets = atomicity == ActionCollectionAtomicity.ATOMIC ? atomicLimit() : defaultLimit();
        if (action.execution() != null
                && action.execution().selection() != null
                && action.execution().selection().maxItems() != null
                && action.execution().selection().maxItems() > 0) {
            maxTargets = Math.min(maxTargets, action.execution().selection().maxItems());
        }
        return new BulkOperationContext(
                resourceKey,
                operationId,
                action.operation(),
                BulkMode.DOMAIN_COMMAND,
                atomicity,
                maxTargets,
                currentTenantScope(),
                currentActor(),
                currentCorrelationId()
        );
    }

    private ActionCollectionAtomicity resolveCommandAtomicity(org.praxisplatform.uischema.action.ActionDefinition action) {
        ActionCollectionAtomicity fromAction = action.execution() != null && action.execution().outcome() != null
                ? action.execution().outcome().atomicity()
                : ActionCollectionAtomicity.PER_ITEM;
        if (fromAction == ActionCollectionAtomicity.ATOMIC || fromAction == ActionCollectionAtomicity.PER_ITEM) {
            return fromAction;
        }
        return ActionCollectionAtomicity.PER_ITEM;
    }

    private ActionCollectionAtomicity resolveMethodAtomicity(
            Class<?> controllerClass,
            BulkResourceOperation.Role confirmationRole
    ) {
        for (Method method : controllerClass.getMethods()) {
            BulkResourceOperation role = AnnotatedElementUtils.findMergedAnnotation(method, BulkResourceOperation.class);
            if (role != null && role.value() == confirmationRole) {
                BulkOperation bulkOp = AnnotatedElementUtils.findMergedAnnotation(method, BulkOperation.class);
                if (bulkOp != null && (bulkOp.atomicity() == ActionCollectionAtomicity.ATOMIC
                        || bulkOp.atomicity() == ActionCollectionAtomicity.PER_ITEM)) {
                    return bulkOp.atomicity();
                }
            }
        }
        return ActionCollectionAtomicity.PER_ITEM;
    }

    private CanonicalOperationRef resolveOperationRef(String operationId, String suffix) {
        if (bulkOperations != null) {
            var resolved = bulkOperations.resolveByOperationId(operationId);
            if (resolved.isPresent()) {
                return resolved.get();
            }
        }
        return new CanonicalOperationRef(bulkGroup(), operationId, bulkResourceBasePath() + suffix, "POST");
    }

    private ResponseEntity<RestApiResponse<BulkProposal>> proposalResponse(BulkProposal proposal) {
        var variables = Map.<String, Object>of("proposalId", proposal.proposalId());
        String proposalOpId = lifecycleOperationId(BulkResourceOperation.Role.PROPOSAL);
        String resultsOpId = lifecycleOperationId(BulkResourceOperation.Role.PROPOSAL_RESULTS);
        var operations = resolveBulkReadOperations(
                List.of(proposalOpId, resultsOpId),
                Map.of(
                        proposalOpId, "/bulk/proposals/{proposalId}",
                        resultsOpId, "/bulk/proposals/{proposalId}/results"
                )
        );
        Links links = Links.of(
                readLink(operations.get(proposalOpId), variables, "self", null, null),
                readLink(operations.get(resultsOpId), variables, "results", null, null)
        );
        return successEnvelope(ResponseEntity.ok(), proposal, links);
    }

    private ResponseEntity<RestApiResponse<BulkExecution>> executionResponse(BulkExecution execution) {
        var variables = Map.<String, Object>of("executionId", execution.executionId());
        String executionOpId = lifecycleOperationId(BulkResourceOperation.Role.EXECUTION);
        String resultsOpId = lifecycleOperationId(BulkResourceOperation.Role.EXECUTION_RESULTS);
        String proposalOpId = lifecycleOperationId(BulkResourceOperation.Role.PROPOSAL);
        var operations = resolveBulkReadOperations(
                List.of(executionOpId, resultsOpId, proposalOpId),
                Map.of(
                        executionOpId, "/bulk/executions/{executionId}",
                        resultsOpId, "/bulk/executions/{executionId}/results",
                        proposalOpId, "/bulk/proposals/{proposalId}"
                )
        );
        Links links = Links.of(
                readLink(operations.get(executionOpId), variables, "self", null, null),
                readLink(operations.get(resultsOpId), variables, "results", null, null),
                readLink(operations.get(proposalOpId), Map.of("proposalId", execution.proposalId()), "proposal", null, null)
        );
        return successEnvelope(ResponseEntity.ok(), execution, links);
    }

    private <T> ResponseEntity<RestApiResponse<CursorPage<T>>> resultsResponse(
            CursorPage<T> page,
            String operationId,
            Map<String, ?> variables,
            String after
    ) {
        String fallbackSuffix = variables.containsKey("proposalId")
                ? "/bulk/proposals/{proposalId}/results"
                : "/bulk/executions/{executionId}/results";
        var op = resolveBulkReadOperations(List.of(operationId), Map.of(operationId, fallbackSuffix)).get(operationId);
        var links = new ArrayList<Link>();
        links.add(readLink(op, variables, "self", page.size(), after));
        if (page.next() != null) {
            links.add(readLink(op, variables, "next", page.size(), page.next()));
        }
        if (page.prev() != null) {
            links.add(readLink(op, variables, "prev", page.size(), page.prev()));
        }
        return successEnvelope(ResponseEntity.ok(), page, Links.of(links));
    }

    private Map<String, CanonicalOperationRef> resolveBulkReadOperations(
            List<String> operationIds,
            Map<String, String> fallbackSuffixes
    ) {
        Set<String> uniqueIds = new LinkedHashSet<>(operationIds);
        Map<String, CanonicalOperationRef> resolved = new LinkedHashMap<>();
        if (bulkOperations instanceof BatchCanonicalOperationResolver batchResolver) {
            resolved.putAll(batchResolver.resolveByOperationIdsForScope(uniqueIds, null));
        } else if (bulkOperations != null) {
            for (String opId : uniqueIds) {
                bulkOperations.resolveByOperationId(opId).ifPresent(ref -> resolved.put(opId, ref));
            }
        }
        String basePath = bulkResourceBasePath();
        String group = bulkGroup();
        for (String opId : uniqueIds) {
            resolved.computeIfAbsent(opId, id -> new CanonicalOperationRef(
                    group, id, basePath + fallbackSuffixes.getOrDefault(id, ""), "GET"));
        }
        return resolved;
    }

    private Link readLink(
            CanonicalOperationRef operation,
            Map<String, ?> variables,
            String rel,
            Integer size,
            String after
    ) {
        var uri = ServletUriComponentsBuilder.fromCurrentContextPath().path(operation.path());
        if (size != null) {
            uri.queryParam("size", size);
        }
        if (after != null) {
            uri.queryParam("after", after);
        }
        return Link.of(uri.buildAndExpand(variables).encode().toUriString(), rel);
    }

    private String lifecycleOperationId(BulkResourceOperation.Role role) {
        Class<?> userClass = ClassUtils.getUserClass(this);
        BulkResourceOperations declaration =
                AnnotatedElementUtils.findMergedAnnotation(userClass, BulkResourceOperations.class);
        if (declaration != null) {
            String resolved = BulkControllerOperationIds.lifecycleOperationId(userClass, declaration, role);
            if (!resolved.isBlank()) {
                return resolved;
            }
        }
        String key = bulkResourceKey();
        return switch (role) {
            case PROPOSAL -> key + ".bulk.proposal";
            case PROPOSAL_RESULTS -> key + ".bulk.proposal-results";
            case EXECUTION -> key + ".bulk.execution";
            case EXECUTION_RESULTS -> key + ".bulk.execution-results";
            case CANCEL -> key + ".bulk.cancel";
            default -> throw new IllegalArgumentException("Unsupported lifecycle role: " + role);
        };
    }

    private String bulkResourceKey() {
        ApiResource resource = AnnotatedElementUtils.findMergedAnnotation(
                ClassUtils.getUserClass(this), ApiResource.class);
        if (resource == null || resource.resourceKey().isBlank()) {
            throw new IllegalStateException("@ApiResource with non-blank resourceKey is required.");
        }
        return resource.resourceKey().trim();
    }

    private String bulkResourceBasePath() {
        ApiResource resource = AnnotatedElementUtils.findMergedAnnotation(
                ClassUtils.getUserClass(this), ApiResource.class);
        return (resource == null || resource.value().length == 0) ? "" : resource.value()[0];
    }

    private String bulkGroup() {
        ApiGroup group = AnnotatedElementUtils.findMergedAnnotation(
                ClassUtils.getUserClass(this), ApiGroup.class);
        return (group == null || group.value().isBlank()) ? "default" : group.value().trim();
    }

    private String currentTenantScope() {
        return bulkTenantScopeResolver != null ? bulkTenantScopeResolver.currentTenantScope() : "default";
    }

    private String currentActor() {
        return bulkTenantScopeResolver != null ? bulkTenantScopeResolver.currentActor() : "anonymous";
    }

    private String currentCorrelationId() {
        return bulkTenantScopeResolver != null ? bulkTenantScopeResolver.currentCorrelationId() : null;
    }

    private int defaultLimit() {
        return bulkProperties != null ? bulkProperties.getDefaultMaxTargets() : 200;
    }

    private int atomicLimit() {
        return bulkProperties != null ? bulkProperties.getAtomicMaxTargets() : 50;
    }
}
