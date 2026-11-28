package org.praxisplatform.bulk.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.swagger.v3.oas.annotations.Operation;
import jakarta.validation.Valid;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.praxisplatform.bulk.api.BulkOperationEngine;
import org.praxisplatform.bulk.autoconfig.PraxisBulkProperties;
import org.praxisplatform.bulk.spi.BulkAuthorizationGuard;
import org.praxisplatform.bulk.spi.BulkResourceBinding;
import org.praxisplatform.bulk.spi.BulkResourceBindingResolver;
import org.praxisplatform.bulk.web.AbstractBulkResourceController;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.action.ActionDefinition;
import org.praxisplatform.uischema.action.ActionExecutionContract;
import org.praxisplatform.uischema.action.ActionOutcomeMode;
import org.praxisplatform.uischema.action.ActionOutcomePolicy;
import org.praxisplatform.uischema.action.ActionPreconditionPolicy;
import org.praxisplatform.uischema.action.ActionRefreshPolicy;
import org.praxisplatform.uischema.action.ActionResourceVersionTransport;
import org.praxisplatform.uischema.action.ActionScope;
import org.praxisplatform.uischema.action.ActionSelectionPolicy;
import org.praxisplatform.uischema.action.ActionInteractionPolicy;
import org.praxisplatform.uischema.annotation.ApiGroup;
import org.praxisplatform.uischema.annotation.ApiResource;
import org.praxisplatform.uischema.annotation.BulkEditable;
import org.praxisplatform.uischema.annotation.BulkOperation;
import org.praxisplatform.uischema.annotation.WorkflowAction;
import org.praxisplatform.uischema.bulk.BulkCommandEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkConfirmationRequest;
import org.praxisplatform.uischema.bulk.BulkDomainCommandAdapter;
import org.praxisplatform.uischema.bulk.BulkDomainResourceAdapter;
import org.praxisplatform.uischema.bulk.BulkEditableFields;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkExecutionContract;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkIdentityCodec;
import org.praxisplatform.uischema.bulk.BulkIdentityCodecs;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposal;
import org.praxisplatform.uischema.bulk.BulkResourceOperation;
import org.praxisplatform.uischema.bulk.BulkResourceOperationBindings;
import org.praxisplatform.uischema.bulk.BulkResourceOperations;
import org.praxisplatform.uischema.bulk.BulkSelectionMode;
import org.praxisplatform.uischema.capability.AnnotationDrivenResourceStructuralCapabilityResolver;
import org.praxisplatform.uischema.capability.OpenApiCanonicalCapabilityResolver;
import org.praxisplatform.uischema.capability.ResourceStructuralCapabilities;
import org.praxisplatform.uischema.filter.dto.GenericFilterDTO;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;
import org.praxisplatform.uischema.openapi.OpenApiCanonicalOperationResolver;
import org.praxisplatform.uischema.openapi.OpenApiDocumentService;
import org.praxisplatform.uischema.rest.response.RestApiResponse;
import org.praxisplatform.uischema.schema.FilteredSchemaReferenceResolver;
import org.praxisplatform.uischema.service.base.BaseResourceService;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockServletContext;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.context.support.AnnotationConfigWebApplicationContext;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

@Tag("unit")
class DefaultBulkCapabilityContractProviderTest {

    private static final String RESOURCE_KEY = "hr.items";
    private static final String GROUP = "hr";

    @Test
    void projectsCrudUpdateContractsAndDomainCommandActionContracts() throws Exception {
        try (AnnotationConfigWebApplicationContext ctx = webContext()) {
            DefaultBulkCapabilityContractProvider provider = createProvider(
                    ctx,
                    new PraxisBulkProperties(),
                    new BulkAuthorizationGuard() {}
            );

            Map<String, BulkExecutionContract> crud = provider.resourceContracts(RESOURCE_KEY);
            assertThat(crud).containsOnlyKeys("bulk-update", "bulk-update-items");

            BulkExecutionContract uniform = crud.get("bulk-update");
            assertThat(uniform.mode()).isEqualTo(BulkMode.UNIFORM_UPDATE);
            assertThat(uniform.selectionModes()).containsExactly(BulkSelectionMode.EXPLICIT, BulkSelectionMode.QUERY);
            assertThat(uniform.executionModes()).containsExactly(BulkExecutionMode.SYNC);
            assertThat(uniform.atomicity()).isEqualTo(ActionCollectionAtomicity.PER_ITEM);
            assertThat(uniform.editableFields()).isNotNull();
            assertThat(uniform.editableFields().writableFields()).containsExactly("department", "status");
            assertThat(uniform.editableFields().clearableFields()).containsExactly("department");
            assertThat(uniform.evaluationOperation().operation().operationId()).isEqualTo("hr.items.bulk.update.evaluate");
            assertThat(uniform.confirmationOperation().operation().operationId()).isEqualTo("hr.items.bulk.update");

            BulkExecutionContract perItem = crud.get("bulk-update-items");
            assertThat(perItem.mode()).isEqualTo(BulkMode.PER_ITEM_UPDATE);
            assertThat(perItem.selectionModes()).containsExactly(BulkSelectionMode.EXPLICIT);
            assertThat(perItem.editableFields()).isNotNull();
            assertThat(perItem.editableFields().writableFields()).containsExactly("department", "status");

            ActionDefinition actionDef = approveActionDefinition(50);
            Map<String, ActionExecutionContract> actions = provider.actionContracts(List.of(actionDef));
            assertThat(actions).containsOnlyKeys("hr.items.bulk-approve");

            ActionExecutionContract enriched = actions.get("hr.items.bulk-approve");
            assertThat(enriched.bulk()).isNotNull();
            assertThat(enriched.bulk().mode()).isEqualTo(BulkMode.DOMAIN_COMMAND);
            assertThat(enriched.bulk().atomicity()).isEqualTo(ActionCollectionAtomicity.ATOMIC);
            assertThat(enriched.bulk().selectionModes()).containsExactly(BulkSelectionMode.EXPLICIT);
            assertThat(enriched.bulk().executionModes()).containsExactly(BulkExecutionMode.SYNC);
            assertThat(enriched.bulk().parametersPointer()).isEqualTo("/properties/parameters");
            assertThat(enriched.bulk().limits().maxTargets()).isEqualTo(50);
            assertThat(enriched.bulk().limits().proposalLifetimeMillis()).isEqualTo(600_000L);
            assertThat(enriched.bulk().limits().unitDeadlineMillis()).isEqualTo(5_000L);

            // action.execution().selection().maxItems() caps limits.maxTargets in projected ActionExecutionContract
            Map<String, ActionExecutionContract> cappedActions =
                    provider.actionContracts(List.of(approveActionDefinition(15)));
            assertThat(cappedActions.get("hr.items.bulk-approve").bulk().limits().maxTargets()).isEqualTo(15);
        }
    }

    @Test
    void respectsPropertyOptOutAuthorizationGuardDisablingAndFailClosedBindingCheck() throws Exception {
        try (AnnotationConfigWebApplicationContext ctx = webContext()) {
            PraxisBulkProperties props = new PraxisBulkProperties();
            PraxisBulkProperties.OperationOverride disableUniform = new PraxisBulkProperties.OperationOverride();
            disableUniform.setEnabled(false);
            props.getOperations().put("hr.items.bulk.update", disableUniform);

            BulkAuthorizationGuard denyApprove = new BulkAuthorizationGuard() {
                @Override
                public boolean isOperationEnabled(String resourceKey, String operationId) {
                    return !"hr.items.bulk-approve".equals(operationId);
                }
            };

            DefaultBulkCapabilityContractProvider provider = createProvider(ctx, props, denyApprove);

            Map<String, BulkExecutionContract> crud = provider.resourceContracts(RESOURCE_KEY);
            assertThat(crud).containsOnlyKeys("bulk-update-items");
            assertThat(crud).doesNotContainKey("bulk-update");

            Map<String, ActionExecutionContract> actions = provider.actionContracts(List.of(approveActionDefinition(50)));
            assertThat(actions).isEmpty();

            // Fail-closed when BulkResourceBinding is absent or domain command adapter is omitted
            DefaultBulkCapabilityContractProvider unboundProvider = createProvider(
                    ctx, new PraxisBulkProperties(), new BulkAuthorizationGuard() {}, key -> Optional.empty());
            assertThat(unboundProvider.resourceContracts(RESOURCE_KEY)).isEmpty();
            assertThat(unboundProvider.actionContracts(List.of(approveActionDefinition(50)))).isEmpty();

            BulkEditableFields partialEditable = compiledEditableFields(ctx.getBean(ObjectMapper.class));
            @SuppressWarnings({"unchecked", "rawtypes"})
            BulkResourceBinding<Long, ItemFilter> bindingWithoutCommand = new BulkResourceBinding<>(
                    RESOURCE_KEY,
                    mock(BulkDomainResourceAdapter.class),
                    (BulkIdentityCodec) BulkIdentityCodecs.longs(),
                    partialEditable,
                    Map.of());
            DefaultBulkCapabilityContractProvider missingCmdProvider = createProvider(
                    ctx,
                    new PraxisBulkProperties(),
                    new BulkAuthorizationGuard() {},
                    key -> RESOURCE_KEY.equals(key) ? Optional.of(bindingWithoutCommand) : Optional.empty());
            assertThat(missingCmdProvider.resourceContracts(RESOURCE_KEY)).containsOnlyKeys("bulk-update", "bulk-update-items");
            assertThat(missingCmdProvider.actionContracts(List.of(approveActionDefinition(50)))).isEmpty();
        }
    }

    private DefaultBulkCapabilityContractProvider createProvider(
            AnnotationConfigWebApplicationContext ctx,
            PraxisBulkProperties properties,
            BulkAuthorizationGuard guard
    ) throws Exception {
        ObjectMapper mapper = ctx.getBean(ObjectMapper.class);
        BulkEditableFields editable = compiledEditableFields(mapper);
        @SuppressWarnings({"unchecked", "rawtypes"})
        BulkResourceBinding<Long, ItemFilter> binding = new BulkResourceBinding<>(
                RESOURCE_KEY,
                mock(BulkDomainResourceAdapter.class),
                (BulkIdentityCodec) BulkIdentityCodecs.longs(),
                editable,
                Map.of("hr.items.bulk-approve", mock(BulkDomainCommandAdapter.class)));
        return createProvider(
                ctx,
                properties,
                guard,
                key -> RESOURCE_KEY.equals(key) ? Optional.of(binding) : Optional.empty());
    }

    private DefaultBulkCapabilityContractProvider createProvider(
            AnnotationConfigWebApplicationContext ctx,
            PraxisBulkProperties properties,
            BulkAuthorizationGuard guard,
            BulkResourceBindingResolver bindingResolver
    ) throws Exception {
        RequestMappingHandlerMapping mvc = ctx.getBean(RequestMappingHandlerMapping.class);
        BulkResourceOperationBindings bindings = BulkResourceOperationBindings.from(mvc);
        assertThat(bindings.diagnostics()).isEmpty();

        ObjectMapper mapper = ctx.getBean(ObjectMapper.class);
        OpenApiDocumentService docs = new StubOpenApiDocuments(openApiDocument(mapper));
        FilteredSchemaReferenceResolver schemaRefs = new FilteredSchemaReferenceResolver();
        OpenApiCanonicalOperationResolver opResolver =
                new OpenApiCanonicalOperationResolver(docs, mvc, bindings, List.of(GROUP));
        OpenApiCanonicalCapabilityResolver capResolver = new OpenApiCanonicalCapabilityResolver(
                docs,
                new AnnotationDrivenResourceStructuralCapabilityResolver(mvc, ctx)
        );
        return new DefaultBulkCapabilityContractProvider(
                bindings,
                opResolver,
                docs,
                schemaRefs,
                capResolver,
                bindingResolver,
                guard,
                properties
        );
    }

    @Test
    void projectsActionContractWhenExecutionContractIsNull() throws Exception {
        try (AnnotationConfigWebApplicationContext ctx = webContext()) {
            DefaultBulkCapabilityContractProvider provider = createProvider(
                    ctx,
                    new PraxisBulkProperties(),
                    new BulkAuthorizationGuard() {}
            );
            ActionDefinition base = approveActionDefinition(50);
            ActionDefinition nullExecAction = new ActionDefinition(
                    base.id(),
                    base.resourceKey(),
                    base.resourcePath(),
                    base.group(),
                    base.scope(),
                    base.title(),
                    base.description(),
                    base.operation(),
                    base.requestSchema(),
                    base.responseSchema(),
                    base.order(),
                    base.successMessage(),
                    base.requiredAuthorities(),
                    base.allowedStates(),
                    base.tags(),
                    null,
                    null,
                    null
            );
            Map<String, ActionExecutionContract> actions = provider.actionContracts(List.of(nullExecAction));
            assertThat(actions).containsOnlyKeys("hr.items.bulk-approve");
            assertThat(actions.get("hr.items.bulk-approve").bulk()).isNotNull();
            assertThat(actions.get("hr.items.bulk-approve").bulk().parametersPointer())
                    .isEqualTo("/properties/parameters");
        }
    }

    private BulkEditableFields compiledEditableFields(ObjectMapper mapper) throws Exception {
        ObjectNode putSchema = (ObjectNode) mapper.readTree("""
                {
                  "type": "object",
                  "properties": {
                    "id": { "type": "integer", "readOnly": true },
                    "department": { "type": ["string", "null"] },
                    "status": { "type": "string" },
                    "internalNotes": { "type": "string" }
                  }
                }
                """);
        return BulkEditableFields.compile(
                mapper,
                mapper.constructType(ItemUpdateDto.class),
                putSchema,
                io.swagger.v3.oas.models.SpecVersion.V31,
                java.util.Set.of("id"));
    }

    private AnnotationConfigWebApplicationContext webContext() {
        AnnotationConfigWebApplicationContext ctx = new AnnotationConfigWebApplicationContext();
        ctx.setServletContext(new MockServletContext());
        ctx.register(TestConfig.class, ItemsBulkController.class);
        ctx.refresh();
        return ctx;
    }

    private ActionDefinition approveActionDefinition(int maxItems) {
        FilteredSchemaReferenceResolver refs = new FilteredSchemaReferenceResolver();
        CanonicalOperationRef op = new CanonicalOperationRef(
                GROUP, "hr.items.bulk-approve", "/api/items/actions/bulk-approve", "POST");
        return new ActionDefinition(
                "approveSelected",
                RESOURCE_KEY,
                "/api/items",
                GROUP,
                ActionScope.COLLECTION,
                "Approve selected",
                "",
                op,
                refs.resolve(op.path(), op.method(), "request", false, null, null, "id", false),
                refs.resolve(op.path(), op.method(), "response", false, null, null, "id", false),
                10,
                "Approved",
                List.of("HR_APPROVE"),
                List.of(),
                List.of("workflow"),
                new ActionExecutionContract(
                        new ActionInteractionPolicy(null, null, false, false),
                        new ActionPreconditionPolicy(null, null, null, ActionResourceVersionTransport.NONE),
                        new ActionSelectionPolicy(null, null, maxItems),
                        new ActionOutcomePolicy(ActionOutcomeMode.SINGLE, ActionCollectionAtomicity.ATOMIC),
                        new ActionRefreshPolicy(false, true, true, true, List.of())
                ),
                null,
                null
        );
    }

    private JsonNode openApiDocument(ObjectMapper mapper) throws Exception {
        ObjectNode root = mapper.createObjectNode();
        root.put("openapi", "3.1.0");
        ObjectNode components = root.putObject("components");
        ObjectNode schemas = components.putObject("schemas");
        schemas.putObject("BulkGeneric")
                .put("type", "object")
                .putObject("properties")
                .putObject("accepted")
                .put("type", "boolean");
        ObjectNode paths = root.putObject("paths");

        ObjectNode putSchema = (ObjectNode) mapper.readTree("""
                {
                  "type": "object",
                  "properties": {
                    "id": { "type": "integer", "readOnly": true },
                    "department": { "type": ["string", "null"] },
                    "status": { "type": "string" },
                    "internalNotes": { "type": "string" }
                  }
                }
                """);
        ObjectNode commandEvalSchema = (ObjectNode) mapper.readTree("""
                {
                  "type": "object",
                  "properties": {
                    "executionMode": { "type": "string" },
                    "selection": { "type": "object" },
                    "parameters": {
                      "type": "object",
                      "properties": {
                        "reason": { "type": "string" }
                      }
                    }
                  }
                }
                """);
        schemas.set("ApproveCommandEvalRequest", commandEvalSchema);
        ObjectNode commandEvalRef = mapper.createObjectNode()
                .put("$ref", "#/components/schemas/ApproveCommandEvalRequest");
        ObjectNode genericObject = mapper.createObjectNode().put("type", "object");

        addOp(paths, "/api/items/{id}", "put", "hr.items.update", putSchema);
        addOp(paths, "/api/items/bulk/update/evaluation", "post", "hr.items.bulk.update.evaluate", genericObject);
        addOp(paths, "/api/items/bulk/update", "post", "hr.items.bulk.update", genericObject);
        addOp(paths, "/api/items/bulk/update-items/evaluation", "post", "hr.items.bulk.update-items.evaluate", genericObject);
        addOp(paths, "/api/items/bulk/update-items", "post", "hr.items.bulk.update-items", genericObject);
        addOp(paths, "/api/items/bulk/proposals/{proposalId}", "get", "hr.items.bulk.proposal", null);
        addOp(paths, "/api/items/bulk/proposals/{proposalId}/results", "get", "hr.items.bulk.proposal-results", null);
        addOp(paths, "/api/items/bulk/executions/{executionId}", "get", "hr.items.bulk.execution", null);
        addOp(paths, "/api/items/bulk/executions/{executionId}/results", "get", "hr.items.bulk.execution-results", null);
        addOp(paths, "/api/items/bulk/executions/{executionId}/cancel", "post", "hr.items.bulk.cancel", null);
        addOp(paths, "/api/items/actions/bulk-approve/evaluation", "post", "hr.items.bulk-approve.evaluate", commandEvalRef);
        addOp(paths, "/api/items/actions/bulk-approve", "post", "hr.items.bulk-approve", genericObject);
        return root;
    }

    private void addOp(
            ObjectNode paths,
            String path,
            String method,
            String operationId,
            ObjectNode requestSchema
    ) {
        ObjectNode pathNode = paths.has(path) ? (ObjectNode) paths.get(path) : paths.putObject(path);
        ObjectNode op = pathNode.putObject(method);
        op.put("operationId", operationId);
        if (requestSchema != null) {
            op.putObject("requestBody").putObject("content")
                    .putObject("application/json").set("schema", requestSchema.deepCopy());
        }
        op.putObject("responses").putObject("200").putObject("content")
                .putObject("application/json").putObject("schema").put("$ref", "#/components/schemas/BulkGeneric");
    }

    @Configuration
    @EnableWebMvc
    static class TestConfig {
        @Bean
        ObjectMapper objectMapper() {
            return new ObjectMapper();
        }

        @Bean
        BulkOperationEngine bulkOperationEngine() {
            return mock(BulkOperationEngine.class);
        }
    }

    public static class ItemDto {
        public Long id;
        public String department;
        public String status;
    }

    public static class ItemFilter implements GenericFilterDTO {}

    public static class ItemCreateDto {
        public String department;
        public String status;
    }

    public static class ItemUpdateDto {
        public Long id;
        @BulkEditable(allowClear = true)
        public String department;
        @BulkEditable
        public String status;
        public String internalNotes;
    }

    public record ApproveParams(String reason) {}

    @RestController
    @ApiGroup(GROUP)
    @ApiResource(value = "/api/items", resourceKey = RESOURCE_KEY)
    @BulkResourceOperations(updateSourceOperationId = "hr.items.update", protectedUpdateFields = {"id"})
    static class ItemsBulkController
            extends AbstractBulkResourceController<ItemDto, Long, ItemFilter, ItemCreateDto, ItemUpdateDto> {

        private final BaseResourceService<ItemDto, Long, ItemFilter, ItemCreateDto, ItemUpdateDto> service;

        @SuppressWarnings("unchecked")
        ItemsBulkController() {
            this.service = mock(BaseResourceService.class);
            when(service.getIdFieldName()).thenReturn("id");
            when(service.getStructuralCapabilities()).thenReturn(ResourceStructuralCapabilities.unsupported());
        }

        @Override
        protected BaseResourceService<ItemDto, Long, ItemFilter, ItemCreateDto, ItemUpdateDto> getService() {
            return service;
        }

        @Override
        protected Long getResponseId(ItemDto dto) {
            return dto == null ? null : dto.id;
        }

        @Override
        @PutMapping("/{id}")
        @BulkResourceOperation(BulkResourceOperation.Role.UPDATE_SOURCE)
        @Operation(operationId = "hr.items.update")
        public ResponseEntity<RestApiResponse<ItemDto>> update(
                @PathVariable Long id,
                @Valid @RequestBody ItemUpdateDto dto
        ) {
            return ResponseEntity.ok(RestApiResponse.success(new ItemDto(), null));
        }

        @PostMapping("/actions/bulk-approve/evaluation")
        @Operation(operationId = "hr.items.bulk-approve.evaluate")
        public ResponseEntity<RestApiResponse<BulkProposal>> evaluateApprove(
                @RequestBody BulkCommandEvaluationRequest<ApproveParams, Long, ItemFilter> request
        ) {
            return evaluateBulkDomainCommand("approveSelected", request);
        }

        @PostMapping("/actions/bulk-approve")
        @BulkOperation(
                mode = BulkMode.DOMAIN_COMMAND,
                evaluationOperationId = "hr.items.bulk-approve.evaluate",
                atomicity = ActionCollectionAtomicity.ATOMIC
        )
        @WorkflowAction(
                id = "approveSelected",
                title = "Approve selected",
                scope = ActionScope.COLLECTION,
                atomicity = ActionCollectionAtomicity.ATOMIC,
                requiredAuthorities = {"HR_APPROVE"}
        )
        @Operation(operationId = "hr.items.bulk-approve")
        public ResponseEntity<RestApiResponse<BulkExecution>> confirmApprove(
                @RequestBody BulkConfirmationRequest request,
                @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey
        ) {
            return confirmBulkDomainCommand("approveSelected", request, idempotencyKey);
        }
    }

    private static final class StubOpenApiDocuments implements OpenApiDocumentService {
        private final JsonNode document;

        private StubOpenApiDocuments(JsonNode document) {
            this.document = document;
        }

        @Override
        public String resolveGroupFromPath(String path) {
            return GROUP;
        }

        @Override
        public JsonNode getDocumentForGroup(String groupName) {
            return getDocumentForGroupStrict(groupName);
        }

        @Override
        public JsonNode getDocumentForGroupStrict(String groupName) {
            if (!GROUP.equals(groupName)) {
                throw new IllegalStateException("Unexpected OpenAPI group: " + groupName);
            }
            return document.deepCopy();
        }

        @Override
        public String getOrComputeSchemaHash(String schemaId, Supplier<JsonNode> payloadSupplier) {
            return "test-hash";
        }

        @Override
        public void clearCaches() {}
    }
}
