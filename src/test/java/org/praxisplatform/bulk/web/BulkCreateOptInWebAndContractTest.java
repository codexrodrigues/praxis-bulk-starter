package org.praxisplatform.bulk.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.hasSize;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.swagger.v3.oas.annotations.Operation;
import jakarta.validation.Valid;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.constraints.NotBlank;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.praxisplatform.bulk.api.BulkOperationEngine;
import org.praxisplatform.bulk.autoconfig.PraxisBulkProperties;
import org.praxisplatform.bulk.engine.AutoDiscoveredBulkResourceBindingResolver;
import org.praxisplatform.bulk.engine.BulkMessageResolver;
import org.praxisplatform.bulk.engine.BulkMetricsRecorder;
import org.praxisplatform.bulk.engine.DefaultBulkCapabilityContractProvider;
import org.praxisplatform.bulk.engine.DefaultBulkDiagnosticTranslator;
import org.praxisplatform.bulk.engine.DefaultBulkIntentRedactor;
import org.praxisplatform.bulk.engine.DefaultBulkOperationEngine;
import org.praxisplatform.bulk.engine.SpringSyncBulkExecutor;
import org.praxisplatform.bulk.spi.BulkAuthorizationGuard;
import org.praxisplatform.bulk.spi.BulkBindingContributionContext;
import org.praxisplatform.bulk.spi.BulkDomainCreateAdapter;
import org.praxisplatform.bulk.spi.BulkResourceBinding;
import org.praxisplatform.bulk.spi.BulkResourceBindingResolver;
import org.praxisplatform.bulk.spi.BulkTenantScopeResolver;
import org.praxisplatform.bulk.store.memory.InMemoryBulkStore;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.annotation.ApiGroup;
import org.praxisplatform.uischema.annotation.ApiResource;
import org.praxisplatform.uischema.annotation.BulkEditable;
import org.praxisplatform.uischema.annotation.BulkOperation;
import org.praxisplatform.uischema.bulk.BulkApprovalPolicy;
import org.praxisplatform.uischema.bulk.BulkConfirmationRequest;
import org.praxisplatform.uischema.bulk.BulkDomainResourceAdapter;
import org.praxisplatform.uischema.bulk.BulkEditableFields;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkExecutionContract;
import org.praxisplatform.uischema.bulk.BulkFieldChange;
import org.praxisplatform.uischema.bulk.BulkIdentityCodec;
import org.praxisplatform.uischema.bulk.BulkIdentityCodecs;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkResourceOperation;
import org.praxisplatform.uischema.bulk.BulkResourceOperationBindings;
import org.praxisplatform.uischema.bulk.BulkResourceOperations;
import org.praxisplatform.uischema.bulk.PraxisBulkProtocolHttpMessageConverter;
import org.praxisplatform.uischema.capability.AnnotationDrivenResourceStructuralCapabilityResolver;
import org.praxisplatform.uischema.capability.AvailabilityDecision;
import org.praxisplatform.uischema.capability.CapabilityService;
import org.praxisplatform.uischema.capability.OpenApiCanonicalCapabilityResolver;
import org.praxisplatform.uischema.capability.ResourceStructuralCapabilities;
import org.praxisplatform.uischema.concurrency.ResourceVersionEtagService;
import org.praxisplatform.uischema.filter.dto.GenericFilterDTO;
import org.praxisplatform.uischema.mapper.base.ResourceMapper;
import org.praxisplatform.uischema.openapi.OpenApiCanonicalOperationResolver;
import org.praxisplatform.uischema.openapi.OpenApiDocumentService;
import org.praxisplatform.uischema.repository.base.BaseCrudRepository;
import org.praxisplatform.uischema.rest.response.RestApiResponse;
import org.praxisplatform.uischema.schema.FilteredSchemaReferenceResolver;
import org.praxisplatform.uischema.service.base.AbstractBaseResourceService;
import org.praxisplatform.uischema.service.base.BaseResourceService;
import org.praxisplatform.uischema.service.base.DuplicateDraftResourceService;
import org.praxisplatform.uischema.service.base.ResourceMutationContext;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageConverter;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.mock.web.MockServletContext;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.context.support.AnnotationConfigWebApplicationContext;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

@Tag("unit")
class BulkCreateOptInWebAndContractTest {

    private AnnotationConfigWebApplicationContext ctx;
    private MockMvc mockMvc;
    private ObjectMapper mapper;
    private WebEnv env;

    @BeforeEach
    void setUp() {
        ctx = new AnnotationConfigWebApplicationContext();
        ctx.setServletContext(new MockServletContext());
        ctx.register(
                TestWebConfig.class,
                LegacyBulkController.class,
                LegacyDuplicateDraftController.class,
                OptInBulkCreateController.class,
                FourEyesDuplicateDraftCreateController.class,
                MinimalFourEyesBulkCreateController.class
        );
        ctx.refresh();
        mockMvc = MockMvcBuilders.webAppContextSetup(ctx).build();
        mapper = ctx.getBean(ObjectMapper.class);
        env = ctx.getBean(WebEnv.class);
    }

    @AfterEach
    void tearDown() {
        if (ctx != null) {
            ctx.close();
        }
    }

    @Test
    void existingBulkControllersExposeZeroBulkCreateRoutesWhileOptInSubclassesExposeCleanBindings() throws Exception {
        RequestMappingHandlerMapping mapping = ctx.getBean(RequestMappingHandlerMapping.class);
        Set<String> allPatterns = mapping.getHandlerMethods().keySet().stream()
                .flatMap(info -> info.getPatternValues().stream())
                .collect(Collectors.toSet());

        // Existing non-opt-in controllers MUST NOT gain /bulk/create or /bulk/create/evaluation
        assertThat(allPatterns).doesNotContain(
                "/api/legacy/bulk/create",
                "/api/legacy/bulk/create/evaluation",
                "/api/legacy-draft/bulk/create",
                "/api/legacy-draft/bulk/create/evaluation"
        );
        // Opt-in subclasses DO expose /bulk/create and /bulk/create/evaluation
        assertThat(allPatterns).contains(
                "/api/optin/bulk/create",
                "/api/optin/bulk/create/evaluation",
                "/api/foureyes/bulk/create",
                "/api/foureyes/bulk/create/evaluation",
                "/api/foureyes/{id}/duplicate-draft"
        );

        // Verify metadata-starter BulkResourceOperationBindings parses ALL four controllers with ZERO diagnostics
        BulkResourceOperationBindings bindings = BulkResourceOperationBindings.from(mapping);
        assertThat(bindings.diagnostics()).isEmpty();

        // Calling /api/legacy/bulk/create/evaluation returns 404 (not mapped)
        mockMvc.perform(post("/api/legacy/bulk/create/evaluation")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"executionMode\":\"SYNC\",\"items\":[{\"clientItemId\":\"row:0\",\"payload\":{\"nome\":\"Ana\"}}]}"))
                .andExpect(status().isNotFound());
        mockMvc.perform(post("/api/legacy-draft/bulk/create/evaluation")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"executionMode\":\"SYNC\",\"items\":[{\"clientItemId\":\"row:0\",\"payload\":{\"nome\":\"Ana\"}}]}"))
                .andExpect(status().isNotFound());
    }

    @Test
    void httpFourEyesBulkCreatePerOperationRequestSizeAndCapabilityContractProjectionWorkEndToEnd() throws Exception {
        // Configure 1 MiB override ONLY for hr.foureyes.bulk.create (never globally)
        var override = new PraxisBulkProperties.OperationOverride();
        override.setMaxRequestBytes(1_048_576);
        env.properties.getOperations().put("hr.foureyes.bulk.create", override);

        // 1. Verify capability contract projection across legacy, opt-in SINGLE_OWNER, and opt-in FOUR_EYES
        RequestMappingHandlerMapping mvc = ctx.getBean(RequestMappingHandlerMapping.class);
        BulkResourceOperationBindings opBindings = BulkResourceOperationBindings.from(mvc);
        OpenApiDocumentService docs = new StubOpenApiDocuments(openApiDocument(mapper));
        FilteredSchemaReferenceResolver schemaRefs = new FilteredSchemaReferenceResolver();
        OpenApiCanonicalOperationResolver opResolver =
                new OpenApiCanonicalOperationResolver(docs, mvc, opBindings, List.of("hr"));
        OpenApiCanonicalCapabilityResolver capResolver = new OpenApiCanonicalCapabilityResolver(
                docs,
                new AnnotationDrivenResourceStructuralCapabilityResolver(mvc, ctx)
        );
        DefaultBulkCapabilityContractProvider contractProvider = new DefaultBulkCapabilityContractProvider(
                opBindings, opResolver, docs, schemaRefs, capResolver, env.bindingResolver,
                new BulkAuthorizationGuard() {}, env.properties
        );

        assertThat(contractProvider.resourceContracts("hr.legacy"))
                .containsOnlyKeys("bulk-update", "bulk-update-items");
        assertThat(contractProvider.resourceContracts("hr.legacy-draft"))
                .containsOnlyKeys("bulk-update", "bulk-update-items");

        Map<String, BulkExecutionContract> optInContracts = contractProvider.resourceContracts("hr.optin");
        assertThat(optInContracts).containsKey("bulk-create");
        BulkExecutionContract singleCreate = optInContracts.get("bulk-create");
        assertThat(singleCreate.mode()).isEqualTo(BulkMode.BULK_CREATE);
        assertThat(singleCreate.editableFields()).isNull();
        assertThat(singleCreate.parametersPointer()).isNull();
        assertThat(singleCreate.approvalPolicy()).isEqualTo(BulkApprovalPolicy.SINGLE_OWNER);
        assertThat(singleCreate.limits().proposalLifetimeMillis()).isEqualTo(600_000L);
        assertThat(singleCreate.limits().maxRequestBytes()).isEqualTo(131_072);

        Map<String, BulkExecutionContract> fourEyesContracts = contractProvider.resourceContracts("hr.foureyes");
        assertThat(fourEyesContracts).containsKey("bulk-create");
        BulkExecutionContract fourEyesCreate = fourEyesContracts.get("bulk-create");
        assertThat(fourEyesCreate.mode()).isEqualTo(BulkMode.BULK_CREATE);
        assertThat(fourEyesCreate.approvalPolicy()).isEqualTo(BulkApprovalPolicy.FOUR_EYES);
        assertThat(fourEyesCreate.limits().proposalLifetimeMillis()).isEqualTo(86_400_000L);
        assertThat(fourEyesCreate.limits().maxRequestBytes()).isEqualTo(1_048_576);

        // Verify capability projection for minimal FOUR_EYES override without repeating @BulkResourceOperation
        Map<String, BulkExecutionContract> minimalFourEyes = contractProvider.resourceContracts("hr.minimal-foureyes");
        assertThat(minimalFourEyes).containsKey("bulk-create");
        assertThat(minimalFourEyes.get("bulk-create").approvalPolicy()).isEqualTo(BulkApprovalPolicy.FOUR_EYES);

        // Fail-closed: if createAdapter is absent, bulk-create is NOT projected
        DefaultBulkCapabilityContractProvider noCreateProvider = new DefaultBulkCapabilityContractProvider(
                opBindings, opResolver, docs, schemaRefs, capResolver,
                key -> env.bindingWithoutCreate(key),
                new BulkAuthorizationGuard() {}, env.properties
        );
        assertThat(noCreateProvider.resourceContracts("hr.optin")).doesNotContainKey("bulk-create");

        // 2. 220KB payload is rejected on /api/optin (global 131_072) but accepted on /api/foureyes (override 1_048_576)
        String bigEvalJson = "{\"executionMode\":\"SYNC\",\"items\":[{\"clientItemId\":\"row:0\",\"payload\":{\"nome\":\"Maria\",\"obs\":\""
                + "a".repeat(200_000) + "\"}}]}";
        mockMvc.perform(post("/api/optin/bulk/create/evaluation")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(bigEvalJson.getBytes(StandardCharsets.UTF_8)))
                .andExpect(status().isUnprocessableEntity())
                .andExpect(jsonPath("$.errors[0].code").value("BULK_REQUEST_TOO_LARGE"));

        env.actor.set("alice");
        MvcResult evalRes = mockMvc.perform(post("/api/foureyes/bulk/create/evaluation")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(bigEvalJson.getBytes(StandardCharsets.UTF_8)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.mode").value("BULK_CREATE"))
                .andExpect(jsonPath("$.data.status").value("READY"))
                .andExpect(jsonPath("$.data.approvalPolicy").value("FOUR_EYES"))
                .andReturn();
        String proposalId = mapper.readTree(evalRes.getResponse().getContentAsString())
                .path("data").path("proposalId").asText();

        // Creator (alice) rejected on FOUR_EYES confirm -> 403
        mockMvc.perform(post("/api/foureyes/bulk/create")
                        .header("Idempotency-Key", "idem-self-http")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"proposalId\":\"" + proposalId + "\"}"))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errors[0].code").value("BULK_FORBIDDEN"));

        // Approver (bob) confirms -> 200 COMPLETED with createdId
        env.actor.set("bob");
        MvcResult confirmRes = mockMvc.perform(post("/api/foureyes/bulk/create")
                        .header("Idempotency-Key", "idem-bob-http")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"proposalId\":\"" + proposalId + "\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("COMPLETED"))
                .andExpect(jsonPath("$.data.mode").value("BULK_CREATE"))
                .andReturn();
        String executionId = mapper.readTree(confirmRes.getResponse().getContentAsString())
                .path("data").path("executionId").asText();

        // Both approver (bob) and creator (alice) can read execution and results; charlie gets 403
        mockMvc.perform(get("/api/foureyes/bulk/executions/{id}/results", executionId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.content", hasSize(1)))
                .andExpect(jsonPath("$.data.content[0].id").value("row:0"))
                .andExpect(jsonPath("$.data.content[0].createdId").value("500"));

        env.actor.set("alice");
        mockMvc.perform(get("/api/foureyes/bulk/executions/{id}", executionId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.executionId").value(executionId));
        mockMvc.perform(get("/api/foureyes/bulk/executions/{id}/results", executionId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.content[0].createdId").value("500"));

        env.actor.set("charlie");
        mockMvc.perform(get("/api/foureyes/bulk/executions/{id}", executionId))
                .andExpect(status().isForbidden());
    }

    @Test
    void autoDiscoveredResolverSynthesizesBulkDomainCreateAdapterWithoutCallingServiceCreateDuringDryRun() {
        AutoCreateService svc = new AutoCreateService();
        AutoCreateController controller = new AutoCreateController(svc);
        org.springframework.beans.factory.support.DefaultListableBeanFactory beanFactory =
                new org.springframework.beans.factory.support.DefaultListableBeanFactory();
        beanFactory.registerSingleton("autoCreateController", controller);

        ObjectMapper localMapper = new ObjectMapper();
        Validator validator = Validation.buildDefaultValidatorFactory().getValidator();
        BulkBindingContributionContext contributionContext = new BulkBindingContributionContext(
                beanFactory,
                providerOf(localMapper),
                providerOf(validator),
                providerOf(mock(ResourceVersionEtagService.class)),
                emptyProvider(),
                emptyProvider(),
                emptyProvider(),
                emptyProvider()
        );
        AutoDiscoveredBulkResourceBindingResolver resolver =
                new AutoDiscoveredBulkResourceBindingResolver(contributionContext);
        BulkResourceBinding<?, ?> resolved = resolver.resolve("hr.auto-create").orElseThrow();
        assertThat(resolved.createAdapter()).isNotNull();

        @SuppressWarnings("unchecked")
        BulkDomainCreateAdapter<Long> adapter = (BulkDomainCreateAdapter<Long>) resolved.createAdapter();

        // Dry-run validates @NotBlank without calling service.create(...)
        var validNode = localMapper.createObjectNode().put("nome", "Carlos");
        var candidate = adapter.evaluateCreate(
                0, "row:0", validNode, ResourceMutationContext.bulkEvaluation(BulkMode.BULK_CREATE, java.time.Instant.now()));
        assertThat(candidate.plan().path("nome").asText()).isEqualTo("Carlos");
        assertThat(svc.createInvocations).isZero();

        // Invalid payload fails Bean Validation during dry-run
        var invalidNode = localMapper.createObjectNode().put("nome", "");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> adapter.evaluateCreate(
                1, "row:1", invalidNode, ResourceMutationContext.bulkEvaluation(BulkMode.BULK_CREATE, java.time.Instant.now())))
                .isInstanceOf(jakarta.validation.ConstraintViolationException.class);
        assertThat(svc.createInvocations).isZero();

        // Confirm calls service.create(...) and returns generated ID
        Long createdId = adapter.create(
                candidate.plan(), ResourceMutationContext.bulkConfirmation(BulkMode.BULK_CREATE, java.time.Instant.now()));
        assertThat(createdId).isEqualTo(77L);
        assertThat(svc.createInvocations).isEqualTo(1);
    }

    private static <T> ObjectProvider<T> providerOf(T instance) {
        @SuppressWarnings("unchecked")
        ObjectProvider<T> provider = mock(ObjectProvider.class);
        when(provider.getObject()).thenReturn(instance);
        when(provider.getIfAvailable()).thenReturn(instance);
        when(provider.getIfAvailable(any())).thenReturn(instance);
        return provider;
    }

    private static <T> ObjectProvider<T> emptyProvider() {
        @SuppressWarnings("unchecked")
        ObjectProvider<T> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(null);
        return provider;
    }

    private static JsonNode openApiDocument(ObjectMapper mapper) throws Exception {
        ObjectNode root = mapper.createObjectNode();
        root.put("openapi", "3.1.0");
        ObjectNode schemas = root.putObject("components").putObject("schemas");
        schemas.putObject("BulkGeneric").put("type", "object").putObject("properties").putObject("ok").put("type", "boolean");
        ObjectNode paths = root.putObject("paths");
        ObjectNode putSchema = (ObjectNode) mapper.readTree("""
                { "type": "object", "properties": { "status": { "type": "string" } } }
                """);
        ObjectNode genericObj = mapper.createObjectNode().put("type", "object");

        for (String[] spec : new String[][]{
                {"/api/legacy", "hr.legacy", "false"},
                {"/api/legacy-draft", "hr.legacy-draft", "false"},
                {"/api/optin", "hr.optin", "true"},
                {"/api/foureyes", "hr.foureyes", "true"},
                {"/api/minimal-foureyes", "hr.minimal-foureyes", "true"}
        }) {
            String base = spec[0];
            String key = spec[1];
            boolean hasCreate = Boolean.parseBoolean(spec[2]);
            addOp(paths, base + "/{id}", "put", key + ".update", putSchema);
            addOp(paths, base + "/bulk/update/evaluation", "post", key + ".bulk.update.evaluate", genericObj);
            addOp(paths, base + "/bulk/update", "post", key + ".bulk.update", genericObj);
            addOp(paths, base + "/bulk/update-items/evaluation", "post", key + ".bulk.update-items.evaluate", genericObj);
            addOp(paths, base + "/bulk/update-items", "post", key + ".bulk.update-items", genericObj);
            if (hasCreate) {
                addOp(paths, base + "/bulk/create/evaluation", "post", key + ".bulk.create.evaluate", genericObj);
                addOp(paths, base + "/bulk/create", "post", key + ".bulk.create", genericObj);
            }
            addOp(paths, base + "/bulk/proposals/{proposalId}", "get", key + ".bulk.proposal", null);
            addOp(paths, base + "/bulk/proposals/{proposalId}/results", "get", key + ".bulk.proposal-results", null);
            addOp(paths, base + "/bulk/executions/{executionId}", "get", key + ".bulk.execution", null);
            addOp(paths, base + "/bulk/executions/{executionId}/results", "get", key + ".bulk.execution-results", null);
            addOp(paths, base + "/bulk/executions/{executionId}/cancel", "post", key + ".bulk.cancel", null);
        }
        return root;
    }

    private static void addOp(ObjectNode paths, String path, String method, String opId, ObjectNode reqSchema) {
        ObjectNode pathNode = paths.has(path) ? (ObjectNode) paths.get(path) : paths.putObject(path);
        ObjectNode op = pathNode.putObject(method);
        op.put("operationId", opId);
        if (reqSchema != null) {
            op.putObject("requestBody").putObject("content").putObject("application/json").set("schema", reqSchema.deepCopy());
        }
        op.putObject("responses").putObject("200").putObject("content").putObject("application/json")
                .putObject("schema").put("$ref", "#/components/schemas/BulkGeneric");
    }

    @Configuration
    @EnableWebMvc
    static class TestWebConfig implements WebMvcConfigurer {
        @Override
        public void configureMessageConverters(List<HttpMessageConverter<?>> converters) {
            ObjectMapper om = objectMapper();
            converters.addFirst(new MappingJackson2HttpMessageConverter(om));
            converters.addFirst(new PraxisBulkProtocolHttpMessageConverter(om, List.of()));
        }

        @Bean ObjectMapper objectMapper() {
            return new ObjectMapper().findAndRegisterModules().disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        }

        @Bean WebEnv webEnv(ObjectMapper mapper) throws Exception { return new WebEnv(mapper); }
        @Bean BulkOperationEngine bulkOperationEngine(WebEnv env) { return env.engine; }
        @Bean BulkTenantScopeResolver bulkTenantScopeResolver(WebEnv env) { return env.tenantResolver; }
        @Bean PraxisBulkProperties praxisBulkProperties(WebEnv env) { return env.properties; }
        @Bean BulkExceptionHandler bulkExceptionHandler() { return new BulkExceptionHandler(); }

        @Bean CapabilityService capabilityService() {
            CapabilityService caps = mock(CapabilityService.class);
            when(caps.collectionOperationAvailability(anyString(), anyString(), anyString()))
                    .thenReturn(AvailabilityDecision.allowAll());
            when(caps.itemOperationAvailability(anyString(), anyString(), anyString(), any()))
                    .thenReturn(AvailabilityDecision.allowAll());
            return caps;
        }
    }

    static final class WebEnv {
        final InMemoryBulkStore store = new InMemoryBulkStore();
        final PraxisBulkProperties properties = new PraxisBulkProperties();
        final AtomicReference<String> actor = new AtomicReference<>("alice");
        final AtomicLong seq = new AtomicLong(500L);
        final BulkTenantScopeResolver tenantResolver = new BulkTenantScopeResolver() {
            @Override public String currentTenantScope() { return "default"; }
            @Override public String currentActor() { return actor.get(); }
        };
        final BulkEditableFields editableFields;
        final BulkResourceBindingResolver bindingResolver;
        final DefaultBulkOperationEngine engine;

        WebEnv(ObjectMapper mapper) throws Exception {
            ObjectNode putSchema = (ObjectNode) mapper.readTree("""
                    { "type": "object", "properties": { "status": { "type": "string" } } }
                    """);
            this.editableFields = BulkEditableFields.compile(
                    mapper, mapper.constructType(PersonUpdateDto.class), putSchema,
                    io.swagger.v3.oas.models.SpecVersion.V31, Set.of());
            BulkDomainCreateAdapter<Long> createAdapter = new BulkDomainCreateAdapter<>() {
                @Override
                public CreateCandidate evaluateCreate(int ordinal, String clientItemId, JsonNode payload, ResourceMutationContext ctx) {
                    return new CreateCandidate(payload.deepCopy(), null);
                }

                @Override
                public Long create(JsonNode plan, ResourceMutationContext ctx) {
                    return seq.getAndIncrement();
                }
            };
            this.bindingResolver = key -> Optional.of(bindingFor(key, createAdapter));
            var txManager = new NoOpTxManager();
            var guard = new BulkAuthorizationGuard() {};
            var redactor = new DefaultBulkIntentRedactor(mapper);
            var translator = new DefaultBulkDiagnosticTranslator();
            var exec = new SpringSyncBulkExecutor(txManager, store, store, guard, translator, properties, true, BulkMessageResolver.defaults(), redactor);
            this.engine = new DefaultBulkOperationEngine(
                    store, store, bindingResolver, tenantResolver, guard, redactor, translator,
                    List.of(exec), txManager, properties, mapper, null, BulkMetricsRecorder.NOOP);
        }

        Optional<BulkResourceBinding<?, ?>> bindingWithoutCreate(String key) {
            return Optional.of(bindingFor(key, null));
        }

        @SuppressWarnings({"unchecked", "rawtypes"})
        private BulkResourceBinding<Long, PersonFilter> bindingFor(String key, BulkDomainCreateAdapter<Long> createAdapter) {
            BulkDomainResourceAdapter<Long, PersonFilter> domainAdapter = new BulkDomainResourceAdapter<>() {
                @Override public PersonFilter readFilter(JsonNode filterNode) { return new PersonFilter(); }
                @Override public List<Long> selectBulkIdentities(PersonFilter f, Collection<Long> inc, Collection<Long> exc, int limit) { return List.of(); }
                @Override public String currentVersion(Long id) { return "v1"; }
                @Override public Candidate evaluate(Long id, String expectedVersion, List<BulkFieldChange> changes, ResourceMutationContext ctx, BulkEditableFields fields) {
                    return new Candidate("v1", null, null);
                }
                @Override public void update(Long id, String expectedVersion, JsonNode plan, ResourceMutationContext ctx) {}
            };
            return new BulkResourceBinding<>(
                    key,
                    domainAdapter,
                    (BulkIdentityCodec) BulkIdentityCodecs.longs(),
                    editableFields,
                    Map.of(),
                    Map.of(),
                    createAdapter
            );
        }
    }

    public static class PersonDto { public Long id; public String nome; public String status; }
    public static class PersonFilter implements GenericFilterDTO {}
    public static class PersonCreateDto { @NotBlank public String nome; public String obs; }
    public static class PersonUpdateDto { @BulkEditable public String status; }

    @RestController
    @ApiGroup("hr")
    @ApiResource(value = "/api/legacy", resourceKey = "hr.legacy")
    @BulkResourceOperations(updateSourceOperationId = "hr.legacy.update")
    static class LegacyBulkController extends AbstractBulkResourceController<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto> {
        private final BaseResourceService<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto> svc = mockResourceService();
        @Override protected BaseResourceService<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto> getService() { return svc; }
        @Override protected Long getResponseId(PersonDto dto) { return dto == null ? null : dto.id; }
        @Override @PutMapping("/{id}") @BulkResourceOperation(BulkResourceOperation.Role.UPDATE_SOURCE) @Operation(operationId = "hr.legacy.update")
        public ResponseEntity<RestApiResponse<PersonDto>> update(@PathVariable Long id, @Valid @RequestBody PersonUpdateDto dto) {
            return ResponseEntity.ok(RestApiResponse.success(new PersonDto(), null));
        }
    }

    @RestController
    @ApiGroup("hr")
    @ApiResource(value = "/api/legacy-draft", resourceKey = "hr.legacy-draft")
    @BulkResourceOperations(updateSourceOperationId = "hr.legacy-draft.update")
    static class LegacyDuplicateDraftController
            extends AbstractBulkDuplicateDraftResourceController<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto, PersonCreateDto> {
        private final DuplicateDraftResourceService<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto, PersonCreateDto> svc = mockDuplicateDraftService();
        @Override protected DuplicateDraftResourceService<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto, PersonCreateDto> getService() { return svc; }
        @Override protected Long getResponseId(PersonDto dto) { return dto == null ? null : dto.id; }
        @Override @PutMapping("/{id}") @BulkResourceOperation(BulkResourceOperation.Role.UPDATE_SOURCE) @Operation(operationId = "hr.legacy-draft.update")
        public ResponseEntity<RestApiResponse<PersonDto>> update(@PathVariable Long id, @Valid @RequestBody PersonUpdateDto dto) {
            return ResponseEntity.ok(RestApiResponse.success(new PersonDto(), null));
        }
    }

    @RestController
    @ApiGroup("hr")
    @ApiResource(value = "/api/optin", resourceKey = "hr.optin")
    @BulkResourceOperations(updateSourceOperationId = "hr.optin.update")
    static class OptInBulkCreateController extends AbstractBulkCreateResourceController<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto> {
        private final BaseResourceService<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto> svc = mockResourceService();
        @Override protected BaseResourceService<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto> getService() { return svc; }
        @Override protected Long getResponseId(PersonDto dto) { return dto == null ? null : dto.id; }
        @Override @PutMapping("/{id}") @BulkResourceOperation(BulkResourceOperation.Role.UPDATE_SOURCE) @Operation(operationId = "hr.optin.update")
        public ResponseEntity<RestApiResponse<PersonDto>> update(@PathVariable Long id, @Valid @RequestBody PersonUpdateDto dto) {
            return ResponseEntity.ok(RestApiResponse.success(new PersonDto(), null));
        }
    }

    @RestController
    @ApiGroup("hr")
    @ApiResource(value = "/api/foureyes", resourceKey = "hr.foureyes")
    @BulkResourceOperations(updateSourceOperationId = "hr.foureyes.update")
    static class FourEyesDuplicateDraftCreateController
            extends AbstractBulkCreateDuplicateDraftResourceController<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto, PersonCreateDto> {
        private final DuplicateDraftResourceService<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto, PersonCreateDto> svc = mockDuplicateDraftService();
        @Override protected DuplicateDraftResourceService<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto, PersonCreateDto> getService() { return svc; }
        @Override protected Long getResponseId(PersonDto dto) { return dto == null ? null : dto.id; }
        @Override @PutMapping("/{id}") @BulkResourceOperation(BulkResourceOperation.Role.UPDATE_SOURCE) @Operation(operationId = "hr.foureyes.update")
        public ResponseEntity<RestApiResponse<PersonDto>> update(@PathVariable Long id, @Valid @RequestBody PersonUpdateDto dto) {
            return ResponseEntity.ok(RestApiResponse.success(new PersonDto(), null));
        }

        @Override
        @PostMapping("/bulk/create")
        @BulkResourceOperation(BulkResourceOperation.Role.CREATE_CONFIRMATION)
        @BulkOperation(
                mode = BulkMode.BULK_CREATE,
                evaluationOperationId = "hr.foureyes.bulk.create.evaluate",
                atomicity = ActionCollectionAtomicity.PER_ITEM,
                approvalPolicy = BulkApprovalPolicy.FOUR_EYES
        )
        public ResponseEntity<RestApiResponse<BulkExecution>> confirmBulkCreate(
                @RequestBody BulkConfirmationRequest request,
                @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey
        ) {
            return super.confirmBulkCreate(request, idempotencyKey);
        }
    }

    @RestController
    @ApiGroup("hr")
    @ApiResource(value = "/api/minimal-foureyes", resourceKey = "hr.minimal-foureyes")
    @BulkResourceOperations(updateSourceOperationId = "hr.minimal-foureyes.update")
    static class MinimalFourEyesBulkCreateController
            extends AbstractBulkCreateResourceController<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto> {
        private final BaseResourceService<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto> svc = mockResourceService();
        @Override protected BaseResourceService<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto> getService() { return svc; }
        @Override protected Long getResponseId(PersonDto dto) { return dto == null ? null : dto.id; }
        @Override @PutMapping("/{id}") @BulkResourceOperation(BulkResourceOperation.Role.UPDATE_SOURCE) @Operation(operationId = "hr.minimal-foureyes.update")
        public ResponseEntity<RestApiResponse<PersonDto>> update(@PathVariable Long id, @Valid @RequestBody PersonUpdateDto dto) {
            return ResponseEntity.ok(RestApiResponse.success(new PersonDto(), null));
        }

        @Override
        @PostMapping("/bulk/create")
        @BulkOperation(
                mode = BulkMode.BULK_CREATE,
                evaluationOperationId = "hr.minimal-foureyes.bulk.create.evaluate",
                atomicity = ActionCollectionAtomicity.PER_ITEM,
                approvalPolicy = BulkApprovalPolicy.FOUR_EYES
        )
        public ResponseEntity<RestApiResponse<BulkExecution>> confirmBulkCreate(
                @RequestBody BulkConfirmationRequest request,
                @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey
        ) {
            return super.confirmBulkCreate(request, idempotencyKey);
        }
    }

    @SuppressWarnings("unchecked")
    private static BaseResourceService<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto> mockResourceService() {
        BaseResourceService<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto> svc = mock(BaseResourceService.class);
        when(svc.getIdFieldName()).thenReturn("id");
        when(svc.getStructuralCapabilities()).thenReturn(ResourceStructuralCapabilities.unsupported());
        return svc;
    }

    @SuppressWarnings("unchecked")
    private static DuplicateDraftResourceService<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto, PersonCreateDto> mockDuplicateDraftService() {
        DuplicateDraftResourceService<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto, PersonCreateDto> svc =
                mock(DuplicateDraftResourceService.class);
        when(svc.getIdFieldName()).thenReturn("id");
        when(svc.getStructuralCapabilities()).thenReturn(ResourceStructuralCapabilities.unsupported());
        return svc;
    }

    @Configuration
    @EnableWebMvc
    static class AutoCreateTestConfig {
        @Bean ObjectMapper objectMapper() { return new ObjectMapper(); }
        @Bean BulkOperationEngine bulkOperationEngine() { return mock(BulkOperationEngine.class); }
        @Bean AutoCreateService autoCreateService() { return new AutoCreateService(); }
    }

    static class AutoEntity { public Long id; public String nome; }

    static class AutoCreateService
            extends AbstractBaseResourceService<AutoEntity, PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto> {
        int createInvocations = 0;

        @SuppressWarnings("unchecked")
        AutoCreateService() {
            super(mock(BaseCrudRepository.class), AutoEntity.class);
        }

        @Override
        @SuppressWarnings("unchecked")
        protected ResourceMapper<AutoEntity, PersonDto, PersonCreateDto, PersonUpdateDto, Long> getResourceMapper() {
            return mock(ResourceMapper.class);
        }

        @Override
        public SavedResult<Long, PersonDto> create(PersonCreateDto dto) {
            createInvocations++;
            PersonDto resp = new PersonDto();
            resp.id = 77L;
            resp.nome = dto.nome;
            return new SavedResult<>(77L, resp);
        }
    }

    @RestController
    @ApiGroup("hr")
    @ApiResource(value = "/api/auto-create", resourceKey = "hr.auto-create")
    static class AutoCreateController
            extends AbstractBulkCreateResourceController<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto> {
        private final AutoCreateService service;
        AutoCreateController(AutoCreateService service) { this.service = service; }
        @Override protected BaseResourceService<PersonDto, Long, PersonFilter, PersonCreateDto, PersonUpdateDto> getService() { return service; }
        @Override protected Long getResponseId(PersonDto dto) { return dto == null ? null : dto.id; }
    }

    private static final class NoOpTxManager extends AbstractPlatformTransactionManager {
        @Override protected Object doGetTransaction() throws TransactionException { return new Object(); }
        @Override protected void doBegin(Object t, TransactionDefinition d) throws TransactionException {}
        @Override protected void doCommit(DefaultTransactionStatus s) throws TransactionException {}
        @Override protected void doRollback(DefaultTransactionStatus s) throws TransactionException {}
    }

    private static final class StubOpenApiDocuments implements OpenApiDocumentService {
        private final JsonNode document;
        StubOpenApiDocuments(JsonNode document) { this.document = document; }
        @Override public String resolveGroupFromPath(String path) { return "hr"; }
        @Override public JsonNode getDocumentForGroup(String groupName) { return document.deepCopy(); }
        @Override public JsonNode getDocumentForGroupStrict(String groupName) { return document.deepCopy(); }
        @Override public String getOrComputeSchemaHash(String schemaId, Supplier<JsonNode> payloadSupplier) { return "h"; }
        @Override public void clearCaches() {}
    }
}
