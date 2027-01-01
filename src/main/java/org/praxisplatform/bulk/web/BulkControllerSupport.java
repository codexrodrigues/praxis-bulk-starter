package org.praxisplatform.bulk.web;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import org.praxisplatform.bulk.api.BulkExecutionException;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.bulk.api.BulkOperationEngine;
import org.praxisplatform.bulk.autoconfig.PraxisBulkProperties;
import org.praxisplatform.bulk.engine.BulkLimitsResolver;
import org.praxisplatform.bulk.spi.BulkTenantScopeResolver;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.action.ActionDefinition;
import org.praxisplatform.uischema.action.ActionDefinitionRegistry;
import org.praxisplatform.uischema.action.ActionScope;
import org.praxisplatform.uischema.annotation.ApiGroup;
import org.praxisplatform.uischema.annotation.ApiResource;
import org.praxisplatform.uischema.annotation.BulkOperation;
import org.praxisplatform.uischema.annotation.WorkflowAction;
import org.praxisplatform.uischema.bulk.BulkApprovalPolicy;
import org.praxisplatform.uischema.bulk.BulkCommandEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkConfirmationRequest;
import org.praxisplatform.uischema.bulk.BulkControllerOperationIds;
import org.praxisplatform.uischema.bulk.BulkCreateEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkItemEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkItemResult;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposal;
import org.praxisplatform.uischema.bulk.BulkProposalItemResult;
import org.praxisplatform.uischema.bulk.BulkResourceOperation;
import org.praxisplatform.uischema.bulk.BulkResourceOperations;
import org.praxisplatform.uischema.bulk.BulkUniformEvaluationRequest;
import org.praxisplatform.uischema.dto.CursorPage;
import org.praxisplatform.uischema.filter.dto.GenericFilterDTO;
import org.praxisplatform.uischema.openapi.BatchCanonicalOperationResolver;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;
import org.praxisplatform.uischema.openapi.CanonicalOperationResolver;
import org.praxisplatform.uischema.openapi.OpenApiDocumentService;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.hateoas.Link;
import org.springframework.hateoas.Links;
import org.springframework.util.ClassUtils;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

/** Shared package-private dispatch, context resolution and HATEOAS helper for bulk controller bases. */
final class BulkControllerSupport {

    record PayloadAndLinks<T>(T payload, Links links) {}

    private BulkControllerSupport() {}

    static <F extends GenericFilterDTO> PayloadAndLinks<BulkProposal> evaluateUniform(
            Object controller,
            BulkOperationEngine engine,
            CanonicalOperationResolver bulkOperations,
            OpenApiDocumentService bulkOpenApiDocuments,
            BulkTenantScopeResolver tenantResolver,
            PraxisBulkProperties properties,
            BulkUniformEvaluationRequest<?, F> request
    ) {
        requireEnabled(properties);
        BulkOperationContext context = updateContext(
                controller, bulkOperations, tenantResolver, properties, false, BulkMode.UNIFORM_UPDATE);
        enforceHttpRequestSize(properties, context.operationId());
        return proposalPayload(controller, bulkOperations, bulkOpenApiDocuments, engine.evaluateUniform(context, request));
    }

    static PayloadAndLinks<BulkExecution> confirmUniform(
            Object controller,
            BulkOperationEngine engine,
            CanonicalOperationResolver bulkOperations,
            OpenApiDocumentService bulkOpenApiDocuments,
            BulkTenantScopeResolver tenantResolver,
            PraxisBulkProperties properties,
            BulkConfirmationRequest request,
            String idempotencyKey
    ) {
        requireEnabled(properties);
        BulkOperationContext context = updateContext(
                controller, bulkOperations, tenantResolver, properties, false, BulkMode.UNIFORM_UPDATE);
        return executionPayload(controller, bulkOperations, bulkOpenApiDocuments, engine.confirm(context, request, idempotencyKey));
    }

    static PayloadAndLinks<BulkProposal> evaluateItems(
            Object controller,
            BulkOperationEngine engine,
            CanonicalOperationResolver bulkOperations,
            OpenApiDocumentService bulkOpenApiDocuments,
            BulkTenantScopeResolver tenantResolver,
            PraxisBulkProperties properties,
            BulkItemEvaluationRequest<?> request
    ) {
        requireEnabled(properties);
        BulkOperationContext context = updateContext(
                controller, bulkOperations, tenantResolver, properties, true, BulkMode.PER_ITEM_UPDATE);
        enforceHttpRequestSize(properties, context.operationId());
        return proposalPayload(controller, bulkOperations, bulkOpenApiDocuments, engine.evaluateItems(context, request));
    }

    static PayloadAndLinks<BulkExecution> confirmItems(
            Object controller,
            BulkOperationEngine engine,
            CanonicalOperationResolver bulkOperations,
            OpenApiDocumentService bulkOpenApiDocuments,
            BulkTenantScopeResolver tenantResolver,
            PraxisBulkProperties properties,
            BulkConfirmationRequest request,
            String idempotencyKey
    ) {
        requireEnabled(properties);
        BulkOperationContext context = updateContext(
                controller, bulkOperations, tenantResolver, properties, true, BulkMode.PER_ITEM_UPDATE);
        return executionPayload(controller, bulkOperations, bulkOpenApiDocuments, engine.confirm(context, request, idempotencyKey));
    }

    static <C> PayloadAndLinks<BulkProposal> evaluateCreate(
            Object controller,
            BulkOperationEngine engine,
            CanonicalOperationResolver bulkOperations,
            OpenApiDocumentService bulkOpenApiDocuments,
            BulkTenantScopeResolver tenantResolver,
            PraxisBulkProperties properties,
            BulkCreateEvaluationRequest<C> request
    ) {
        requireEnabled(properties);
        BulkOperationContext context = createContext(controller, bulkOperations, tenantResolver, properties);
        enforceHttpRequestSize(properties, context.operationId());
        return proposalPayload(controller, bulkOperations, bulkOpenApiDocuments, engine.evaluateCreate(context, request));
    }

    static PayloadAndLinks<BulkExecution> confirmCreate(
            Object controller,
            BulkOperationEngine engine,
            CanonicalOperationResolver bulkOperations,
            OpenApiDocumentService bulkOpenApiDocuments,
            BulkTenantScopeResolver tenantResolver,
            PraxisBulkProperties properties,
            BulkConfirmationRequest request,
            String idempotencyKey
    ) {
        requireEnabled(properties);
        BulkOperationContext context = createContext(controller, bulkOperations, tenantResolver, properties);
        return executionPayload(controller, bulkOperations, bulkOpenApiDocuments, engine.confirm(context, request, idempotencyKey));
    }

    static PayloadAndLinks<BulkProposal> getProposal(
            Object controller,
            BulkOperationEngine engine,
            CanonicalOperationResolver bulkOperations,
            OpenApiDocumentService bulkOpenApiDocuments,
            PraxisBulkProperties properties,
            UUID proposalId
    ) {
        requireEnabled(properties);
        return proposalPayload(
                controller, bulkOperations, bulkOpenApiDocuments, engine.getProposal(bulkResourceKey(controller), proposalId));
    }

    static PayloadAndLinks<CursorPage<BulkProposalItemResult<Object>>> getProposalResults(
            Object controller,
            BulkOperationEngine engine,
            CanonicalOperationResolver bulkOperations,
            OpenApiDocumentService bulkOpenApiDocuments,
            PraxisBulkProperties properties,
            UUID proposalId,
            Integer size,
            String after
    ) {
        requireEnabled(properties);
        int requestedSize = normalizeRequestedSize(size);
        CursorPage<BulkProposalItemResult<Object>> page =
                engine.getProposalResults(bulkResourceKey(controller), proposalId, requestedSize, after);
        return resultsPayload(
                controller,
                bulkOperations,
                bulkOpenApiDocuments,
                page,
                lifecycleOperationId(controller, BulkResourceOperation.Role.PROPOSAL_RESULTS),
                Map.of("proposalId", proposalId),
                after
        );
    }

    static PayloadAndLinks<BulkExecution> getExecution(
            Object controller,
            BulkOperationEngine engine,
            CanonicalOperationResolver bulkOperations,
            OpenApiDocumentService bulkOpenApiDocuments,
            PraxisBulkProperties properties,
            UUID executionId
    ) {
        requireEnabled(properties);
        return executionPayload(
                controller, bulkOperations, bulkOpenApiDocuments, engine.getExecution(bulkResourceKey(controller), executionId));
    }

    static PayloadAndLinks<CursorPage<BulkItemResult<Object>>> getExecutionResults(
            Object controller,
            BulkOperationEngine engine,
            CanonicalOperationResolver bulkOperations,
            OpenApiDocumentService bulkOpenApiDocuments,
            PraxisBulkProperties properties,
            UUID executionId,
            Integer size,
            String after
    ) {
        requireEnabled(properties);
        int requestedSize = normalizeRequestedSize(size);
        CursorPage<BulkItemResult<Object>> page =
                engine.getExecutionResults(bulkResourceKey(controller), executionId, requestedSize, after);
        return resultsPayload(
                controller,
                bulkOperations,
                bulkOpenApiDocuments,
                page,
                lifecycleOperationId(controller, BulkResourceOperation.Role.EXECUTION_RESULTS),
                Map.of("executionId", executionId),
                after
        );
    }

    private static int normalizeRequestedSize(Integer size) {
        if (size == null) {
            return 0;
        }
        if (size < 1) {
            throw BulkExecutionException.badRequest("BULK_INVALID_PAGE_SIZE", "Page size must be at least 1.")
                    .withMessageKey("praxis.bulk.protocol.invalid.page.size");
        }
        return size;
    }

    static PayloadAndLinks<BulkExecution> cancelExecution(
            Object controller,
            BulkOperationEngine engine,
            CanonicalOperationResolver bulkOperations,
            OpenApiDocumentService bulkOpenApiDocuments,
            PraxisBulkProperties properties,
            UUID executionId
    ) {
        requireEnabled(properties);
        return executionPayload(
                controller, bulkOperations, bulkOpenApiDocuments, engine.cancelExecution(bulkResourceKey(controller), executionId));
    }

    static <P, F extends GenericFilterDTO> PayloadAndLinks<BulkProposal> evaluateDomainCommand(
            Object controller,
            BulkOperationEngine engine,
            CanonicalOperationResolver bulkOperations,
            OpenApiDocumentService bulkOpenApiDocuments,
            ActionDefinitionRegistry bulkActions,
            BulkTenantScopeResolver tenantResolver,
            PraxisBulkProperties properties,
            String actionId,
            BulkCommandEvaluationRequest<P, ?, F> request
    ) {
        requireEnabled(properties);
        BulkOperationContext context = commandContext(
                controller, bulkActions, tenantResolver, properties, actionId);
        enforceHttpRequestSize(properties, context.operationId());
        return proposalPayload(
                controller, bulkOperations, bulkOpenApiDocuments, engine.evaluateDomainCommand(context, request));
    }

    static PayloadAndLinks<BulkExecution> confirmDomainCommand(
            Object controller,
            BulkOperationEngine engine,
            CanonicalOperationResolver bulkOperations,
            OpenApiDocumentService bulkOpenApiDocuments,
            ActionDefinitionRegistry bulkActions,
            BulkTenantScopeResolver tenantResolver,
            PraxisBulkProperties properties,
            String actionId,
            BulkConfirmationRequest request,
            String idempotencyKey
    ) {
        requireEnabled(properties);
        BulkOperationContext context = commandContext(
                controller, bulkActions, tenantResolver, properties, actionId);
        return executionPayload(
                controller, bulkOperations, bulkOpenApiDocuments, engine.confirm(context, request, idempotencyKey));
    }

    private static BulkOperationContext updateContext(
            Object controller,
            CanonicalOperationResolver bulkOperations,
            BulkTenantScopeResolver tenantResolver,
            PraxisBulkProperties properties,
            boolean items,
            BulkMode mode
    ) {
        Class<?> controllerClass = ClassUtils.getUserClass(controller);
        String resourceKey = bulkResourceKey(controller);
        String operationId = BulkControllerOperationIds.updateConfirmationId(controllerClass, items);
        BulkResourceOperation.Role confirmationRole =
                items ? BulkResourceOperation.Role.ITEM_CONFIRMATION : BulkResourceOperation.Role.UNIFORM_CONFIRMATION;
        ActionCollectionAtomicity atomicity = resolveMethodAtomicity(controllerClass, confirmationRole);
        BulkApprovalPolicy approvalPolicy = resolveMethodApprovalPolicy(controllerClass, confirmationRole);
        CanonicalOperationRef ref = resolveOperationRef(
                controller, bulkOperations, operationId, items ? "/bulk/update-items" : "/bulk/update");
        int maxTargets = effectiveConfiguredLimit(properties, operationId, atomicity);
        return new BulkOperationContext(
                resourceKey,
                operationId,
                ref,
                mode,
                atomicity,
                maxTargets,
                currentTenantScope(tenantResolver),
                currentActor(tenantResolver),
                currentCorrelationId(tenantResolver),
                approvalPolicy
        );
    }

    private static BulkOperationContext createContext(
            Object controller,
            CanonicalOperationResolver bulkOperations,
            BulkTenantScopeResolver tenantResolver,
            PraxisBulkProperties properties
    ) {
        Class<?> controllerClass = ClassUtils.getUserClass(controller);
        String resourceKey = bulkResourceKey(controller);
        String operationId = BulkControllerOperationIds.createConfirmationId(controllerClass);
        ActionCollectionAtomicity atomicity = resolveMethodAtomicity(
                controllerClass, BulkResourceOperation.Role.CREATE_CONFIRMATION);
        BulkApprovalPolicy approvalPolicy = resolveMethodApprovalPolicy(
                controllerClass, BulkResourceOperation.Role.CREATE_CONFIRMATION);
        CanonicalOperationRef ref = resolveOperationRef(
                controller, bulkOperations, operationId, "/bulk/create");
        int maxTargets = effectiveConfiguredLimit(properties, operationId, atomicity);
        return new BulkOperationContext(
                resourceKey,
                operationId,
                ref,
                BulkMode.BULK_CREATE,
                atomicity,
                maxTargets,
                currentTenantScope(tenantResolver),
                currentActor(tenantResolver),
                currentCorrelationId(tenantResolver),
                approvalPolicy
        );
    }

    private static BulkOperationContext commandContext(
            Object controller,
            ActionDefinitionRegistry bulkActions,
            BulkTenantScopeResolver tenantResolver,
            PraxisBulkProperties properties,
            String actionId
    ) {
        if (bulkActions == null) {
            throw new IllegalStateException("ActionDefinitionRegistry is required for bulk domain commands.");
        }
        String resourceKey = bulkResourceKey(controller);
        var matches = bulkActions.findByResourceKey(resourceKey).stream()
                .filter(action -> action.id().equals(actionId) && action.scope() == ActionScope.COLLECTION)
                .toList();
        if (matches.size() != 1 || matches.getFirst().operation() == null) {
            throw new IllegalStateException("Bulk command must identify one declared collection action: " + actionId);
        }
        ActionDefinition action = matches.getFirst();
        String operationId = action.operation().operationId();
        ActionCollectionAtomicity atomicity = resolveCommandAtomicity(action);
        BulkApprovalPolicy approvalPolicy = resolveCommandApprovalPolicy(
                ClassUtils.getUserClass(controller), actionId, operationId);
        int maxTargets = effectiveConfiguredLimit(properties, operationId, atomicity);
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
                currentTenantScope(tenantResolver),
                currentActor(tenantResolver),
                currentCorrelationId(tenantResolver),
                approvalPolicy
        );
    }

    private static ActionCollectionAtomicity resolveCommandAtomicity(ActionDefinition action) {
        ActionCollectionAtomicity fromAction = action.execution() != null && action.execution().outcome() != null
                ? action.execution().outcome().atomicity()
                : ActionCollectionAtomicity.PER_ITEM;
        if (fromAction == ActionCollectionAtomicity.ATOMIC || fromAction == ActionCollectionAtomicity.PER_ITEM) {
            return fromAction;
        }
        return ActionCollectionAtomicity.PER_ITEM;
    }

    private static BulkApprovalPolicy resolveCommandApprovalPolicy(
            Class<?> controllerClass,
            String actionId,
            String operationId
    ) {
        for (Method method : controllerClass.getMethods()) {
            if (method.isBridge() || method.isSynthetic()) {
                continue;
            }
            BulkOperation bulkOp = AnnotatedElementUtils.findMergedAnnotation(method, BulkOperation.class);
            if (bulkOp == null || bulkOp.mode() != BulkMode.DOMAIN_COMMAND) {
                continue;
            }
            WorkflowAction workflowAction = AnnotatedElementUtils.findMergedAnnotation(method, WorkflowAction.class);
            io.swagger.v3.oas.annotations.Operation openApiOp =
                    AnnotatedElementUtils.findMergedAnnotation(method, io.swagger.v3.oas.annotations.Operation.class);
            boolean matchesAction = workflowAction != null && actionId.equals(workflowAction.id());
            boolean matchesOp = openApiOp != null && operationId.equals(openApiOp.operationId());
            if (matchesAction || matchesOp) {
                return bulkOp.approvalPolicy() == null ? BulkApprovalPolicy.SINGLE_OWNER : bulkOp.approvalPolicy();
            }
        }
        return BulkApprovalPolicy.SINGLE_OWNER;
    }

    private static ActionCollectionAtomicity resolveMethodAtomicity(
            Class<?> controllerClass,
            BulkResourceOperation.Role confirmationRole
    ) {
        for (Method method : controllerClass.getMethods()) {
            if (method.isBridge() || method.isSynthetic()) {
                continue;
            }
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

    private static BulkApprovalPolicy resolveMethodApprovalPolicy(
            Class<?> controllerClass,
            BulkResourceOperation.Role confirmationRole
    ) {
        for (Method method : controllerClass.getMethods()) {
            if (method.isBridge() || method.isSynthetic()) {
                continue;
            }
            BulkResourceOperation role = AnnotatedElementUtils.findMergedAnnotation(method, BulkResourceOperation.class);
            if (role != null && role.value() == confirmationRole) {
                BulkOperation bulkOp = AnnotatedElementUtils.findMergedAnnotation(method, BulkOperation.class);
                if (bulkOp != null && bulkOp.approvalPolicy() != null) {
                    return bulkOp.approvalPolicy();
                }
            }
        }
        return BulkApprovalPolicy.SINGLE_OWNER;
    }

    private static CanonicalOperationRef resolveOperationRef(
            Object controller,
            CanonicalOperationResolver bulkOperations,
            String operationId,
            String suffix
    ) {
        if (bulkOperations != null) {
            var resolved = bulkOperations.resolveByOperationId(operationId);
            if (resolved.isPresent()) {
                return resolved.get();
            }
        }
        String basePath = bulkResourceBasePath(controller);
        String group = resolveFallbackGroup(controller, bulkOperations, basePath);
        return new CanonicalOperationRef(group, operationId, basePath + suffix, "POST");
    }

    private static PayloadAndLinks<BulkProposal> proposalPayload(
            Object controller,
            CanonicalOperationResolver bulkOperations,
            OpenApiDocumentService bulkOpenApiDocuments,
            BulkProposal proposal
    ) {
        var variables = Map.<String, Object>of("proposalId", proposal.proposalId());
        Links links = withBulkLinkScope(bulkOpenApiDocuments, () -> {
            String proposalOpId = lifecycleOperationId(controller, BulkResourceOperation.Role.PROPOSAL);
            String resultsOpId = lifecycleOperationId(controller, BulkResourceOperation.Role.PROPOSAL_RESULTS);
            var operations = resolveBulkReadOperations(
                    controller,
                    bulkOperations,
                    List.of(proposalOpId, resultsOpId),
                    Map.of(
                            proposalOpId, "/bulk/proposals/{proposalId}",
                            resultsOpId, "/bulk/proposals/{proposalId}/results"
                    )
            );
            return Links.of(
                    readLink(operations.get(proposalOpId), variables, "self", null, null),
                    readLink(operations.get(resultsOpId), variables, "results", null, null)
            );
        });
        return new PayloadAndLinks<>(proposal, links);
    }

    private static PayloadAndLinks<BulkExecution> executionPayload(
            Object controller,
            CanonicalOperationResolver bulkOperations,
            OpenApiDocumentService bulkOpenApiDocuments,
            BulkExecution execution
    ) {
        var variables = Map.<String, Object>of("executionId", execution.executionId());
        Links links = withBulkLinkScope(bulkOpenApiDocuments, () -> {
            String executionOpId = lifecycleOperationId(controller, BulkResourceOperation.Role.EXECUTION);
            String resultsOpId = lifecycleOperationId(controller, BulkResourceOperation.Role.EXECUTION_RESULTS);
            String proposalOpId = lifecycleOperationId(controller, BulkResourceOperation.Role.PROPOSAL);
            var operations = resolveBulkReadOperations(
                    controller,
                    bulkOperations,
                    List.of(executionOpId, resultsOpId, proposalOpId),
                    Map.of(
                            executionOpId, "/bulk/executions/{executionId}",
                            resultsOpId, "/bulk/executions/{executionId}/results",
                            proposalOpId, "/bulk/proposals/{proposalId}"
                    )
            );
            return Links.of(
                    readLink(operations.get(executionOpId), variables, "self", null, null),
                    readLink(operations.get(resultsOpId), variables, "results", null, null),
                    readLink(operations.get(proposalOpId), Map.of("proposalId", execution.proposalId()), "proposal", null, null)
            );
        });
        return new PayloadAndLinks<>(execution, links);
    }

    private static <T> PayloadAndLinks<CursorPage<T>> resultsPayload(
            Object controller,
            CanonicalOperationResolver bulkOperations,
            OpenApiDocumentService bulkOpenApiDocuments,
            CursorPage<T> page,
            String operationId,
            Map<String, ?> variables,
            String after
    ) {
        String fallbackSuffix = variables.containsKey("proposalId")
                ? "/bulk/proposals/{proposalId}/results"
                : "/bulk/executions/{executionId}/results";
        String normalizedAfter = (after == null || after.isBlank()) ? null : after.trim();
        Links resultLinks = withBulkLinkScope(bulkOpenApiDocuments, () -> {
            var op = resolveBulkReadOperations(
                    controller, bulkOperations, List.of(operationId), Map.of(operationId, fallbackSuffix)).get(operationId);
            var links = new ArrayList<Link>();
            links.add(readLink(op, variables, "self", page.size(), normalizedAfter));
            if (page.next() != null) {
                links.add(readLink(op, variables, "next", page.size(), page.next()));
            }
            if (page.prev() != null) {
                links.add(readLink(op, variables, "prev", page.size(), page.prev()));
            }
            return Links.of(links);
        });
        return new PayloadAndLinks<>(page, resultLinks);
    }

    private static <T> T withBulkLinkScope(OpenApiDocumentService openApiDocuments, Supplier<T> links) {
        return openApiDocuments != null ? openApiDocuments.withSchemaCacheReadLock(links) : links.get();
    }

    private static Map<String, CanonicalOperationRef> resolveBulkReadOperations(
            Object controller,
            CanonicalOperationResolver bulkOperations,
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
        String basePath = null;
        String group = null;
        for (String opId : uniqueIds) {
            CanonicalOperationRef existing = resolved.get(opId);
            if (existing != null) {
                if (!"GET".equalsIgnoreCase(existing.method())) {
                    throw new IllegalStateException("Bulk read link requires a GET operation: " + opId);
                }
                continue;
            }
            if (basePath == null) {
                basePath = bulkResourceBasePath(controller);
                group = resolveFallbackGroup(controller, bulkOperations, basePath);
            }
            resolved.put(opId, new CanonicalOperationRef(
                    group, opId, basePath + fallbackSuffixes.getOrDefault(opId, ""), "GET"));
        }
        return resolved;
    }

    private static String resolveFallbackGroup(
            Object controller,
            CanonicalOperationResolver bulkOperations,
            String basePath
    ) {
        if (bulkOperations != null && basePath != null && !basePath.isBlank()) {
            String resolvedGroup = bulkOperations.resolveGroup(basePath);
            if (resolvedGroup != null && !resolvedGroup.isBlank()) {
                return resolvedGroup.trim();
            }
        }
        return bulkGroup(controller);
    }

    private static Link readLink(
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

    private static String lifecycleOperationId(Object controller, BulkResourceOperation.Role role) {
        Class<?> userClass = ClassUtils.getUserClass(controller);
        BulkResourceOperations declaration =
                AnnotatedElementUtils.findMergedAnnotation(userClass, BulkResourceOperations.class);
        if (declaration != null) {
            String resolved = BulkControllerOperationIds.lifecycleOperationId(userClass, declaration, role);
            if (!resolved.isBlank()) {
                return resolved;
            }
        }
        String key = bulkResourceKey(controller);
        return switch (role) {
            case PROPOSAL -> key + ".bulk.proposal";
            case PROPOSAL_RESULTS -> key + ".bulk.proposal-results";
            case EXECUTION -> key + ".bulk.execution";
            case EXECUTION_RESULTS -> key + ".bulk.execution-results";
            case CANCEL -> key + ".bulk.cancel";
            default -> throw new IllegalArgumentException("Unsupported lifecycle role: " + role);
        };
    }

    private static String bulkResourceKey(Object controller) {
        Objects.requireNonNull(controller, "controller");
        ApiResource resource = AnnotatedElementUtils.findMergedAnnotation(
                ClassUtils.getUserClass(controller), ApiResource.class);
        if (resource == null || resource.resourceKey().isBlank()) {
            throw new IllegalStateException("@ApiResource with non-blank resourceKey is required.");
        }
        return resource.resourceKey().trim();
    }

    private static String bulkResourceBasePath(Object controller) {
        ApiResource resource = AnnotatedElementUtils.findMergedAnnotation(
                ClassUtils.getUserClass(controller), ApiResource.class);
        return (resource == null || resource.value().length == 0) ? "" : resource.value()[0];
    }

    private static String bulkGroup(Object controller) {
        ApiGroup group = AnnotatedElementUtils.findMergedAnnotation(
                ClassUtils.getUserClass(controller), ApiGroup.class);
        return (group == null || group.value().isBlank()) ? "default" : group.value().trim();
    }

    private static String currentTenantScope(BulkTenantScopeResolver resolver) {
        return resolver != null ? resolver.currentTenantScope() : "default";
    }

    private static String currentActor(BulkTenantScopeResolver resolver) {
        return resolver != null ? resolver.currentActor() : "anonymous";
    }

    private static String currentCorrelationId(BulkTenantScopeResolver resolver) {
        return resolver != null ? resolver.currentCorrelationId() : null;
    }

    private static int effectiveConfiguredLimit(
            PraxisBulkProperties properties,
            String operationId,
            ActionCollectionAtomicity atomicity
    ) {
        return BulkLimitsResolver.maxTargets(properties, operationId, atomicity);
    }

    private static void requireEnabled(PraxisBulkProperties properties) {
        if (properties != null && !properties.isEnabled()) {
            throw BulkExecutionException.disabled();
        }
    }

    private static void enforceHttpRequestSize(PraxisBulkProperties properties, String operationId) {
        var attrs = RequestContextHolder.getRequestAttributes();
        if (attrs instanceof ServletRequestAttributes servletAttrs) {
            long contentLength = servletAttrs.getRequest().getContentLengthLong();
            int maxBytes = BulkLimitsResolver.maxRequestBytes(properties, operationId);
            if (contentLength > maxBytes) {
                throw BulkExecutionException.invalid(
                        "BULK_REQUEST_TOO_LARGE",
                        "Bulk evaluation payload exceeds maximum bytes (" + maxBytes + ").")
                        .withMessageKey("praxis.bulk.protocol.request.too.large.max", maxBytes);
            }
        }
    }
}
