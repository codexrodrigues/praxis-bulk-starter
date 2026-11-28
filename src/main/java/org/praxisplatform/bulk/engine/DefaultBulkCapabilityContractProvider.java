package org.praxisplatform.bulk.engine;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.praxisplatform.bulk.autoconfig.PraxisBulkProperties;
import org.praxisplatform.bulk.spi.BulkAuthorizationGuard;
import org.praxisplatform.bulk.spi.BulkResourceBinding;
import org.praxisplatform.bulk.spi.BulkResourceBindingResolver;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.action.ActionDefinition;
import org.praxisplatform.uischema.action.ActionExecutionContract;
import org.praxisplatform.uischema.action.ActionScope;
import org.praxisplatform.uischema.bulk.BulkCapabilityContractProvider;
import org.praxisplatform.uischema.bulk.BulkControllerOperationIds;
import org.praxisplatform.uischema.bulk.BulkEditableFields;
import org.praxisplatform.uischema.bulk.BulkExecutionContract;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkOperationBinding;
import org.praxisplatform.uischema.bulk.BulkResourceOperation;
import org.praxisplatform.uischema.bulk.BulkResourceOperationBindings;
import org.praxisplatform.uischema.bulk.BulkResourceOperations;
import org.praxisplatform.uischema.bulk.BulkSelectionMode;
import org.praxisplatform.uischema.capability.CanonicalCapabilityResolver;
import org.praxisplatform.uischema.openapi.CanonicalOpenApiGroupSnapshot;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;
import org.praxisplatform.uischema.openapi.CanonicalOperationResolver;
import org.praxisplatform.uischema.openapi.OpenApiDocumentService;
import org.praxisplatform.uischema.schema.CanonicalSchemaRef;
import org.praxisplatform.uischema.schema.SchemaReferenceResolver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.web.method.HandlerMethod;

/**
 * Projects {@link BulkExecutionContract} instances directly from live MVC annotations, OpenAPI
 * schemas, {@link PraxisBulkProperties} and {@link BulkAuthorizationGuard}, replacing legacy
 * database CAS publication state.
 */
public class DefaultBulkCapabilityContractProvider implements BulkCapabilityContractProvider {

    private static final Logger log = LoggerFactory.getLogger(DefaultBulkCapabilityContractProvider.class);

    private final BulkResourceOperationBindings bindings;
    private final CanonicalOperationResolver operationResolver;
    private final OpenApiDocumentService openApiDocuments;
    private final SchemaReferenceResolver schemaReferences;
    private final CanonicalCapabilityResolver capabilities;
    private final ObjectMapper mapper;
    private final BulkResourceBindingResolver bindingResolver;
    private final BulkAuthorizationGuard authorizationGuard;
    private final PraxisBulkProperties properties;

    public DefaultBulkCapabilityContractProvider(
            BulkResourceOperationBindings bindings,
            CanonicalOperationResolver operationResolver,
            OpenApiDocumentService openApiDocuments,
            SchemaReferenceResolver schemaReferences,
            CanonicalCapabilityResolver capabilities,
            ObjectMapper mapper,
            BulkResourceBindingResolver bindingResolver,
            BulkAuthorizationGuard authorizationGuard,
            PraxisBulkProperties properties
    ) {
        this.bindings = Objects.requireNonNull(bindings, "bindings");
        this.operationResolver = Objects.requireNonNull(operationResolver, "operationResolver");
        this.openApiDocuments = Objects.requireNonNull(openApiDocuments, "openApiDocuments");
        this.schemaReferences = Objects.requireNonNull(schemaReferences, "schemaReferences");
        this.capabilities = Objects.requireNonNull(capabilities, "capabilities");
        this.mapper = Objects.requireNonNull(mapper, "mapper");
        this.bindingResolver = Objects.requireNonNull(bindingResolver, "bindingResolver");
        this.authorizationGuard = Objects.requireNonNull(authorizationGuard, "authorizationGuard");
        this.properties = Objects.requireNonNull(properties, "properties");
    }

    @Override
    public Map<String, BulkExecutionContract> resourceContracts(String resourceKey) {
        if (!properties.isEnabled() || resourceKey == null || resourceKey.isBlank()) {
            return Map.of();
        }
        List<BulkOperationBinding> candidates = bindings.bulkOperations().stream()
                .filter(b -> resourceKey.equals(b.resourceKey()))
                .filter(b -> b.mode() != BulkMode.DOMAIN_COMMAND)
                .filter(b -> isOperationEnabled(b.resourceKey(), b.confirmationOperationId()))
                .toList();
        if (candidates.isEmpty()) {
            return Map.of();
        }

        CanonicalOpenApiGroupSnapshot.CaptureScope scope =
                new CanonicalOpenApiGroupSnapshot.CaptureScope(openApiDocuments, false);
        Map<String, BulkExecutionContract> result = new LinkedHashMap<>();
        for (BulkOperationBinding binding : candidates) {
            try {
                BulkExecutionContract contract = buildContract(binding, null, scope);
                if (contract != null) {
                    result.putIfAbsent(contract.crudCapabilityId(), contract);
                }
            } catch (RuntimeException ex) {
                log.debug("Skipping CRUD bulk contract projection for {} / {}: {}",
                        resourceKey, binding.confirmationOperationId(), ex.getMessage());
            }
        }
        return Map.copyOf(result);
    }

    @Override
    public Map<String, ActionExecutionContract> actionContracts(List<ActionDefinition> definitions) {
        if (!properties.isEnabled() || definitions == null || definitions.isEmpty()) {
            return Map.of();
        }
        Map<String, ActionDefinition> collectionByOpId = new LinkedHashMap<>();
        for (ActionDefinition def : definitions) {
            if (def != null && def.scope() == ActionScope.COLLECTION && def.operation() != null) {
                collectionByOpId.put(def.operation().operationId(), def);
            }
        }
        if (collectionByOpId.isEmpty()) {
            return Map.of();
        }

        List<BulkOperationBinding> candidates = bindings.bulkOperations().stream()
                .filter(b -> b.mode() == BulkMode.DOMAIN_COMMAND)
                .filter(b -> collectionByOpId.containsKey(b.confirmationOperationId()))
                .filter(b -> isOperationEnabled(b.resourceKey(), b.confirmationOperationId()))
                .toList();
        if (candidates.isEmpty()) {
            return Map.of();
        }

        CanonicalOpenApiGroupSnapshot.CaptureScope scope =
                new CanonicalOpenApiGroupSnapshot.CaptureScope(openApiDocuments, false);
        Map<String, ActionExecutionContract> result = new LinkedHashMap<>();
        for (BulkOperationBinding binding : candidates) {
            ActionDefinition action = collectionByOpId.get(binding.confirmationOperationId());
            if (action == null) {
                continue;
            }
            try {
                BulkExecutionContract bulk = buildContract(binding, action, scope);
                if (bulk != null) {
                    result.put(action.operation().operationId(), action.execution().withBulk(bulk));
                }
            } catch (RuntimeException ex) {
                log.debug("Skipping action bulk contract projection for {}: {}",
                        action.operation().operationId(), ex.getMessage());
            }
        }
        return Map.copyOf(result);
    }

    private BulkExecutionContract buildContract(
            BulkOperationBinding binding,
            ActionDefinition action,
            CanonicalOpenApiGroupSnapshot.CaptureScope scope
    ) {
        BulkResourceBinding<?, ?> resourceBinding = bindingResolver.resolve(binding.resourceKey()).orElse(null);
        if (resourceBinding == null) {
            log.debug("Skipping bulk contract projection for {} / {}: no BulkResourceBinding registered",
                    binding.resourceKey(), binding.confirmationOperationId());
            return null;
        }
        if (binding.mode() == BulkMode.DOMAIN_COMMAND
                && !resourceBinding.commandAdapters().containsKey(binding.confirmationOperationId())) {
            log.debug("Skipping domain command contract projection for {} / {}: no BulkDomainCommandAdapter registered",
                    binding.resourceKey(), binding.confirmationOperationId());
            return null;
        }

        Class<?> controllerType = binding.confirmationHandler().getBeanType();
        BulkResourceOperations declaration =
                AnnotatedElementUtils.findMergedAnnotation(controllerType, BulkResourceOperations.class);

        CanonicalOperationRef evalRef = resolveOperation(binding.evaluationHandler());
        CanonicalOperationRef confirmRef = resolveOperation(binding.confirmationHandler());
        CanonicalOperationRef proposalRef = resolveLifecycleOperation(
                controllerType, declaration, BulkResourceOperation.Role.PROPOSAL);
        CanonicalOperationRef proposalResultsRef = resolveLifecycleOperation(
                controllerType, declaration, BulkResourceOperation.Role.PROPOSAL_RESULTS);
        CanonicalOperationRef executionRef = resolveLifecycleOperation(
                controllerType, declaration, BulkResourceOperation.Role.EXECUTION);
        CanonicalOperationRef executionResultsRef = resolveLifecycleOperation(
                controllerType, declaration, BulkResourceOperation.Role.EXECUTION_RESULTS);
        CanonicalOperationRef cancelRef = resolveLifecycleOperation(
                controllerType, declaration, BulkResourceOperation.Role.CANCEL);

        if (evalRef == null || confirmRef == null || proposalRef == null
                || proposalResultsRef == null || executionRef == null
                || executionResultsRef == null || cancelRef == null) {
            return null;
        }

        CanonicalOpenApiGroupSnapshot snapshot = scope.capture(evalRef.group());

        BulkExecutionContract.Operation evalOp = bodyOperation(snapshot, evalRef);
        BulkExecutionContract.Operation confirmOp =
                (binding.mode() == BulkMode.DOMAIN_COMMAND && action != null
                        && action.requestSchema() != null && action.responseSchema() != null)
                        ? new BulkExecutionContract.Operation(
                        action.operation(), action.requestSchema(), action.responseSchema())
                        : bodyOperation(snapshot, confirmRef);
        BulkExecutionContract.Operation proposalOp = bodylessOperation(snapshot, proposalRef);
        BulkExecutionContract.Operation proposalResultsOp = bodylessOperation(snapshot, proposalResultsRef);
        BulkExecutionContract.Operation executionOp = bodylessOperation(snapshot, executionRef);
        BulkExecutionContract.Operation executionResultsOp = bodylessOperation(snapshot, executionResultsRef);
        BulkExecutionContract.Operation cancelOp = bodylessOperation(snapshot, cancelRef);

        BulkExecutionContract.EditableFields editableFields = null;
        if (binding.mode() != BulkMode.DOMAIN_COMMAND) {
            editableFields = resolveEditableFields(binding, resourceBinding, snapshot);
            if (editableFields == null) {
                return null;
            }
        }

        String parametersPointer = null;
        if (binding.mode() == BulkMode.DOMAIN_COMMAND) {
            var evalProjection = snapshot.resolveFilteredProjection(
                    evalRef, "request", schemaReferences, capabilities, null, null);
            var resolvedSchema = evalProjection.evidence().has("schema")
                    ? evalProjection.evidence().path("schema")
                    : evalProjection.evidence().path("resolvedSchema");
            boolean hasParams = resolvedSchema.path("properties").has("parameters");
            if (hasParams) {
                parametersPointer = "/properties/parameters";
            }
        }

        List<BulkSelectionMode> selectionModes =
                (binding.mode() == BulkMode.UNIFORM_UPDATE && binding.atomicity() == ActionCollectionAtomicity.PER_ITEM)
                        ? List.of(BulkSelectionMode.EXPLICIT, BulkSelectionMode.QUERY)
                        : List.of(BulkSelectionMode.EXPLICIT);

        BulkExecutionContract.Limits limits = resolveLimits(
                binding.confirmationOperationId(), binding.atomicity(), action);

        return new BulkExecutionContract(
                binding.mode(),
                evalOp,
                confirmOp,
                proposalOp,
                proposalResultsOp,
                executionOp,
                executionResultsOp,
                cancelOp,
                selectionModes,
                List.of(BulkExecutionMode.SYNC),
                binding.atomicity(),
                limits,
                parametersPointer,
                editableFields
        );
    }

    private BulkExecutionContract.Operation bodyOperation(
            CanonicalOpenApiGroupSnapshot snapshot,
            CanonicalOperationRef ref
    ) {
        CanonicalSchemaRef req = snapshot.resolveFilteredProjection(
                ref, "request", schemaReferences, capabilities, null, null).reference();
        CanonicalSchemaRef resp = snapshot.resolveFilteredProjection(
                ref, "response", schemaReferences, capabilities, null, null).reference();
        return new BulkExecutionContract.Operation(ref, req, resp);
    }

    private BulkExecutionContract.Operation bodylessOperation(
            CanonicalOpenApiGroupSnapshot snapshot,
            CanonicalOperationRef ref
    ) {
        CanonicalSchemaRef resp = snapshot.resolveFilteredProjection(
                ref, "response", schemaReferences, capabilities, null, null).reference();
        return new BulkExecutionContract.Operation(ref, null, resp);
    }

    private BulkExecutionContract.EditableFields resolveEditableFields(
            BulkOperationBinding binding,
            BulkResourceBinding<?, ?> resourceBinding,
            CanonicalOpenApiGroupSnapshot snapshot
    ) {
        HandlerMethod updateHandler = binding.updateSourceHandler().orElse(null);
        String updateOpId = binding.updateSourceOperationId().orElse(null);
        if (updateHandler == null || updateOpId == null) {
            return null;
        }
        CanonicalOperationRef putRef = resolveOperation(updateHandler);
        if (putRef == null) {
            return null;
        }
        var putProjection = snapshot.resolveFilteredProjection(
                putRef, "request", schemaReferences, capabilities, null, null);
        CanonicalSchemaRef putReq = putProjection.reference();

        BulkEditableFields compiled = resourceBinding.editableFields();
        if (compiled == null || compiled.writableFields(binding.mode()).isEmpty()) {
            return null;
        }
        var putSchema = putProjection.evidence().has("resolvedSchema")
                ? putProjection.evidence().path("resolvedSchema")
                : putProjection.evidence().path("schema");
        var propertiesNode = putSchema.path("properties");
        if (compiled.writableFields(binding.mode()).stream().anyMatch(field -> !propertiesNode.has(field))) {
            log.debug("Skipping bulk contract projection for {} / {}: filtered unit PUT does not materialize editable fields",
                    binding.resourceKey(), binding.confirmationOperationId());
            return null;
        }
        return new BulkExecutionContract.EditableFields(
                putRef,
                putReq,
                compiled.writableFields(binding.mode()).stream().sorted().toList(),
                compiled.clearableFields(binding.mode()).stream().sorted().toList()
        );
    }

    private CanonicalOperationRef resolveOperation(HandlerMethod handler) {
        return bindings.mappingFor(handler)
                .map(mapping -> operationResolver.resolve(handler, mapping))
                .orElse(null);
    }

    private CanonicalOperationRef resolveLifecycleOperation(
            Class<?> controllerType,
            BulkResourceOperations declaration,
            BulkResourceOperation.Role role
    ) {
        String opId = BulkControllerOperationIds.lifecycleOperationId(controllerType, declaration, role);
        if (opId == null || opId.isBlank()) {
            return null;
        }
        return bindings.handlerFor(opId)
                .flatMap(handler -> bindings.mappingFor(handler)
                        .map(mapping -> operationResolver.resolve(handler, mapping)))
                .orElse(null);
    }

    private BulkExecutionContract.Limits resolveLimits(
            String operationId,
            ActionCollectionAtomicity atomicity,
            ActionDefinition action
    ) {
        var override = properties.getOperations().get(operationId);
        int ceiling = atomicity == ActionCollectionAtomicity.ATOMIC ? 50 : 200;
        int configuredMaxTargets = (override != null && override.getMaxTargets() != null)
                ? override.getMaxTargets()
                : (atomicity == ActionCollectionAtomicity.ATOMIC
                ? properties.getAtomicMaxTargets()
                : properties.getDefaultMaxTargets());
        int maxTargets = Math.max(1, Math.min(ceiling, configuredMaxTargets));
        if (action != null
                && action.execution() != null
                && action.execution().selection() != null
                && action.execution().selection().maxItems() != null
                && action.execution().selection().maxItems() > 0) {
            maxTargets = Math.max(1, Math.min(maxTargets, action.execution().selection().maxItems()));
        }

        int maxRequestBytes = (override != null && override.getMaxRequestBytes() != null)
                ? override.getMaxRequestBytes()
                : properties.getMaxRequestBytes();
        maxRequestBytes = Math.max(1024, Math.min(8 * 1024 * 1024, maxRequestBytes));

        Duration ttl = (override != null && override.getProposalTtl() != null)
                ? override.getProposalTtl()
                : properties.getProposalTtl();
        long ttlMillis = Math.max(1_000L, Math.min(900_000L, ttl.toMillis()));

        Duration deadline = (override != null && override.getUnitDeadline() != null)
                ? override.getUnitDeadline()
                : properties.getUnitDeadline();
        long deadlineMillis = Math.max(100L, Math.min(5_000L, deadline.toMillis()));

        return new BulkExecutionContract.Limits(maxTargets, maxRequestBytes, ttlMillis, deadlineMillis);
    }

    private boolean isOperationEnabled(String resourceKey, String operationId) {
        var override = properties.getOperations().get(operationId);
        if (override != null && Boolean.FALSE.equals(override.getEnabled())) {
            return false;
        }
        return authorizationGuard.isOperationEnabled(resourceKey, operationId);
    }
}
