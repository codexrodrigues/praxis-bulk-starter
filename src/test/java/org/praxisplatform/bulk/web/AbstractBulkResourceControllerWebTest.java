package org.praxisplatform.bulk.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.swagger.v3.oas.annotations.Operation;
import jakarta.validation.Valid;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.praxisplatform.bulk.api.BulkExecutionException;
import org.praxisplatform.bulk.api.BulkOperationEngine;
import org.praxisplatform.bulk.autoconfig.PraxisBulkProperties;
import org.praxisplatform.bulk.engine.DefaultBulkDiagnosticTranslator;
import org.praxisplatform.bulk.engine.DefaultBulkIntentRedactor;
import org.praxisplatform.bulk.engine.DefaultBulkOperationEngine;
import org.praxisplatform.bulk.engine.SpringSyncBulkExecutor;
import org.praxisplatform.bulk.model.StoredBulkProposal;
import org.praxisplatform.bulk.model.StoredBulkProposalItem;
import org.praxisplatform.bulk.model.WireIdType;
import org.praxisplatform.bulk.spi.BulkAuthorizationGuard;
import org.praxisplatform.bulk.spi.BulkResourceBinding;
import org.praxisplatform.bulk.spi.BulkTenantScopeResolver;
import org.praxisplatform.bulk.store.memory.InMemoryBulkStore;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.action.ActionDefinition;
import org.praxisplatform.uischema.action.ActionDefinitionRegistry;
import org.praxisplatform.uischema.action.ActionExecutionContract;
import org.praxisplatform.uischema.action.ActionInteractionPolicy;
import org.praxisplatform.uischema.action.ActionOutcomeMode;
import org.praxisplatform.uischema.action.ActionOutcomePolicy;
import org.praxisplatform.uischema.action.ActionPreconditionPolicy;
import org.praxisplatform.uischema.action.ActionRefreshPolicy;
import org.praxisplatform.uischema.action.ActionResourceVersionTransport;
import org.praxisplatform.uischema.action.ActionScope;
import org.praxisplatform.uischema.action.ActionSelectionPolicy;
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
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkFieldChange;
import org.praxisplatform.uischema.bulk.BulkIdentityCodecs;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposal;
import org.praxisplatform.uischema.bulk.BulkProposalItemResult;
import org.praxisplatform.uischema.bulk.BulkProposalStatus;
import org.praxisplatform.uischema.bulk.BulkProposalTotals;
import org.praxisplatform.uischema.bulk.BulkResourceOperation;
import org.praxisplatform.uischema.bulk.BulkResourceOperationBindings;
import org.praxisplatform.uischema.bulk.BulkResourceOperations;
import org.praxisplatform.uischema.capability.AvailabilityDecision;
import org.praxisplatform.uischema.capability.CapabilityService;
import org.praxisplatform.uischema.capability.ResourceStructuralCapabilities;
import org.praxisplatform.uischema.dto.CursorPage;
import org.praxisplatform.uischema.filter.dto.GenericFilterDTO;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;
import org.praxisplatform.uischema.rest.response.RestApiResponse;
import org.praxisplatform.uischema.schema.CanonicalSchemaRef;
import org.praxisplatform.uischema.service.base.BaseResourceService;
import org.praxisplatform.uischema.service.base.DuplicateDraftResourceService;
import org.praxisplatform.uischema.service.base.ResourceMutationContext;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageConverter;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.mock.web.MockServletContext;
import org.springframework.test.web.client.MockRestServiceServer;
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
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.RestClient;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@Tag("unit")
class AbstractBulkResourceControllerWebTest {

    private AnnotationConfigWebApplicationContext ctx;
    private MockMvc mockMvc;
    private WebFixture fixture;
    private ObjectMapper mapper;

    @BeforeEach
    void setUp() throws Exception {
        ctx = new AnnotationConfigWebApplicationContext();
        ctx.setServletContext(new MockServletContext());
        ctx.register(TestMvcConfig.class, ItemsController.class, DraftItemsController.class);
        ctx.refresh();
        mockMvc = MockMvcBuilders.webAppContextSetup(ctx).build();
        fixture = ctx.getBean(WebFixture.class);
        mapper = ctx.getBean(ObjectMapper.class);
    }

    @AfterEach
    void tearDown() {
        if (ctx != null) {
            ctx.close();
        }
    }

    @Test
    void uniformUpdateLifecycleAndCursorPaginationFollowCanonicalEnvelopes() throws Exception {
        String evalBody = """
                {
                  "executionMode": "SYNC",
                  "selection": {
                    "mode": "EXPLICIT",
                    "targets": [
                      { "id": "1", "expectedVersion": "v1" },
                      { "id": "2", "expectedVersion": "v1" }
                    ]
                  },
                  "changes": [
                    { "field": "status", "operator": "SET", "value": "APPROVED" }
                  ]
                }
                """;

        MvcResult evalResult = mockMvc.perform(post("/api/items/bulk/update/evaluation")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(evalBody))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("success"))
                .andExpect(jsonPath("$.data.status").value("READY"))
                .andExpect(jsonPath("$.data.mode").value("UNIFORM_UPDATE"))
                .andExpect(jsonPath("$._links.self.href").value(containsString("/api/items/bulk/proposals/")))
                .andExpect(jsonPath("$._links.results.href").value(containsString("/results")))
                .andReturn();

        String proposalId = mapper.readTree(evalResult.getResponse().getContentAsString())
                .path("data").path("proposalId").asText();

        mockMvc.perform(get("/api/items/bulk/proposals/{id}", proposalId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.proposalId").value(proposalId))
                .andExpect(jsonPath("$.data.totals.executable").value(2));

        MvcResult page1Proposal = mockMvc.perform(get("/api/items/bulk/proposals/{id}/results", proposalId)
                        .param("size", "1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.content", hasSize(1)))
                .andExpect(jsonPath("$.data.content[0].id").value("1"))
                .andExpect(jsonPath("$._links.self.href").value(containsString("size=1")))
                .andExpect(jsonPath("$._links.next.href").value(containsString("after=")))
                .andReturn();

        String nextProposalCursor = mapper.readTree(page1Proposal.getResponse().getContentAsString())
                .path("data").path("next").asText();

        mockMvc.perform(get("/api/items/bulk/proposals/{id}/results", proposalId)
                        .param("size", "1")
                        .param("after", nextProposalCursor))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.content", hasSize(1)))
                .andExpect(jsonPath("$.data.content[0].id").value("2"));

        MvcResult confirmResult = mockMvc.perform(post("/api/items/bulk/update")
                        .header("Idempotency-Key", "idem-uniform-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"proposalId\":\"" + proposalId + "\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("success"))
                .andExpect(jsonPath("$.data.status").value("COMPLETED"))
                .andExpect(jsonPath("$.data.totals.confirmed").value(2))
                .andExpect(jsonPath("$._links.self.href").value(containsString("/api/items/bulk/executions/")))
                .andExpect(jsonPath("$._links.results.href").value(containsString("/results")))
                .andExpect(jsonPath("$._links.proposal.href").value(containsString(proposalId)))
                .andReturn();

        String executionId = mapper.readTree(confirmResult.getResponse().getContentAsString())
                .path("data").path("executionId").asText();

        mockMvc.perform(get("/api/items/bulk/executions/{id}", executionId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.executionId").value(executionId))
                .andExpect(jsonPath("$.data.status").value("COMPLETED"));

        MvcResult page1Exec = mockMvc.perform(get("/api/items/bulk/executions/{id}/results", executionId)
                        .param("size", "1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.content", hasSize(1)))
                .andExpect(jsonPath("$.data.content[0].id").value("1"))
                .andExpect(jsonPath("$.data.content[0].status").value("CONFIRMED"))
                .andExpect(jsonPath("$._links.next.href").exists())
                .andReturn();

        String nextExecCursor = mapper.readTree(page1Exec.getResponse().getContentAsString())
                .path("data").path("next").asText();

        mockMvc.perform(get("/api/items/bulk/executions/{id}/results", executionId)
                        .param("size", "1")
                        .param("after", nextExecCursor))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.content", hasSize(1)))
                .andExpect(jsonPath("$.data.content[0].id").value("2"));
    }

    @Test
    void perItemUpdateAndDomainCommandAndCancelRoutesWorkEndToEnd() throws Exception {
        String perItemEval = """
                {
                  "executionMode": "SYNC",
                  "items": [
                    {
                      "id": "1",
                      "expectedVersion": "v1",
                      "changes": [ { "field": "status", "operator": "SET", "value": "REVIEW" } ]
                    },
                    {
                      "id": "2",
                      "expectedVersion": "v1",
                      "changes": [ { "field": "status", "operator": "CLEAR" } ]
                    }
                  ]
                }
                """;
        MvcResult itemEvalRes = mockMvc.perform(post("/api/items/bulk/update-items/evaluation")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(perItemEval))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.mode").value("PER_ITEM_UPDATE"))
                .andExpect(jsonPath("$.data.status").value("READY"))
                .andReturn();
        String itemProposalId = mapper.readTree(itemEvalRes.getResponse().getContentAsString())
                .path("data").path("proposalId").asText();

        mockMvc.perform(post("/api/items/bulk/update-items")
                        .header("Idempotency-Key", "idem-items-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"proposalId\":\"" + itemProposalId + "\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.mode").value("PER_ITEM_UPDATE"))
                .andExpect(jsonPath("$.data.status").value("COMPLETED"));

        String cmdEval = """
                {
                  "executionMode": "SYNC",
                  "selection": {
                    "mode": "EXPLICIT",
                    "targets": [ { "id": "1", "expectedVersion": "v2" } ]
                  },
                  "parameters": { "reason": "Quarterly close" }
                }
                """;
        MvcResult cmdEvalRes = mockMvc.perform(post("/api/items/actions/bulk-approve/evaluation")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(cmdEval))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.mode").value("DOMAIN_COMMAND"))
                .andExpect(jsonPath("$.data.status").value("READY"))
                .andReturn();
        String cmdProposalId = mapper.readTree(cmdEvalRes.getResponse().getContentAsString())
                .path("data").path("proposalId").asText();

        mockMvc.perform(post("/api/items/actions/bulk-approve")
                        .header("Idempotency-Key", "idem-cmd-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"proposalId\":\"" + cmdProposalId + "\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.mode").value("DOMAIN_COMMAND"))
                .andExpect(jsonPath("$.data.status").value("COMPLETED"));

        UUID activeExecutionId = fixture.seedRunningExecution();
        mockMvc.perform(post("/api/items/bulk/executions/{id}/cancel", activeExecutionId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.executionId").value(activeExecutionId.toString()))
                .andExpect(jsonPath("$.data.status").value("CANCEL_REQUESTED"));
    }

    private static Stream<RuntimeException> evaluationOutages() {
        var builder = RestClient.builder();
        var policy = MockRestServiceServer.bindTo(builder).build();
        String uri = "https://policy.invalid/internal-policy-endpoint";
        policy.expect(requestTo(uri)).andRespond(withStatus(HttpStatus.SERVICE_UNAVAILABLE)
                .header("X-Policy-Trace", "internal policy trace").body("internal policy key"));
        var clientFailure = assertThrows(HttpServerErrorException.ServiceUnavailable.class,
                () -> builder.build().get().uri(uri).retrieve().toBodilessEntity());
        policy.verify();
        return Stream.of(clientFailure, new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,
                "internal policy endpoint", new IllegalStateException("internal policy key")));
    }

    @ParameterizedTest
    @MethodSource("evaluationOutages")
    void policyOutageBlocksTheProposalWithASanitizedItemDiagnostic(RuntimeException outage) throws Exception {
        fixture.evaluationFailure = new IllegalStateException("internal adapter detail", outage);

        MvcResult evaluation = mockMvc.perform(post("/api/items/bulk/update/evaluation")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "executionMode": "SYNC",
                                  "selection": {"mode": "EXPLICIT", "targets": [{"id": "1", "expectedVersion": "v1"}]},
                                  "changes": [{"field": "status", "operator": "SET", "value": "APPROVED"}]
                                }
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("BLOCKED"))
                .andExpect(jsonPath("$.data.totals.blocked").value(1))
                .andExpect(jsonPath("$.data.totals.executable").value(0))
                .andReturn();
        String proposalId = mapper.readTree(evaluation.getResponse().getContentAsString())
                .path("data").path("proposalId").asText();
        MvcResult results = mockMvc.perform(get("/api/items/bulk/proposals/{id}/results", proposalId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.content[0].decision").value("BLOCKED"))
                .andExpect(jsonPath("$.data.content[0].diagnostics[0].category").value("UNAVAILABLE"))
                .andExpect(jsonPath("$.data.content[0].diagnostics[0].code").value("BULK_UNAVAILABLE"))
                .andReturn();
        assertThat(results.getResponse().getContentAsString())
                .doesNotContain("internal adapter detail", "internal policy endpoint", "internal policy key",
                        "internal policy trace", "policy.invalid");

        mockMvc.perform(post("/api/items/bulk/update")
                        .header("Idempotency-Key", "policy-outage")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of("proposalId", proposalId))))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errors[0].code").value("BULK_PROPOSAL_BLOCKED"));
        assertThat(fixture.items.get(1L)).containsExactly("v1", "PENDING");
    }

    @Test
    void mapsBulkExceptionsToHttpStatusesAndPropagatesCorrelationId() throws Exception {
        String evalBody = """
                {
                  "executionMode": "SYNC",
                  "selection": {
                    "mode": "EXPLICIT",
                    "targets": [ { "id": "1", "expectedVersion": "v1" } ]
                  },
                  "changes": [
                    { "field": "status", "operator": "SET", "value": "APPROVED" }
                  ]
                }
                """;

        MvcResult eval1 = mockMvc.perform(post("/api/items/bulk/update/evaluation")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(evalBody))
                .andExpect(status().isOk())
                .andReturn();
        String proposal1 = mapper.readTree(eval1.getResponse().getContentAsString())
                .path("data").path("proposalId").asText();

        MvcResult eval2 = mockMvc.perform(post("/api/items/bulk/update/evaluation")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(evalBody))
                .andExpect(status().isOk())
                .andReturn();
        String proposal2 = mapper.readTree(eval2.getResponse().getContentAsString())
                .path("data").path("proposalId").asText();

        // 403 Forbidden (different actor)
        fixture.actor = "bob";
        mockMvc.perform(get("/api/items/bulk/proposals/{id}", proposal1)
                        .header("X-Correlation-ID", "corr-403"))
                .andExpect(status().isForbidden())
                .andExpect(header().string("X-Correlation-ID", "corr-403"))
                .andExpect(jsonPath("$.status").value("failure"))
                .andExpect(jsonPath("$.errors[0].code").value("BULK_FORBIDDEN"))
                .andExpect(jsonPath("$.errors[0].correlationId").value("corr-403"));
        fixture.actor = "alice";

        // 404 Not Found
        mockMvc.perform(get("/api/items/bulk/proposals/{id}", UUID.randomUUID())
                        .header("X-Correlation-ID", "corr-404"))
                .andExpect(status().isNotFound())
                .andExpect(header().string("X-Correlation-ID", "corr-404"))
                .andExpect(jsonPath("$.errors[0].code").value("BULK_PROPOSAL_NOT_FOUND"));

        // 409 Idempotency Conflict
        mockMvc.perform(post("/api/items/bulk/update")
                        .header("Idempotency-Key", "shared-idem")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"proposalId\":\"" + proposal1 + "\"}"))
                .andExpect(status().isOk());

        mockMvc.perform(post("/api/items/bulk/update")
                        .header("Idempotency-Key", "shared-idem")
                        .header("X-Correlation-ID", "corr-409")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"proposalId\":\"" + proposal2 + "\"}"))
                .andExpect(status().isConflict())
                .andExpect(header().string("X-Correlation-ID", "corr-409"))
                .andExpect(jsonPath("$.errors[0].code").value("BULK_IDEMPOTENCY_KEY_CONFLICT"));

        // 410 Gone (expired proposal)
        UUID expiredId = fixture.seedExpiredProposal();
        mockMvc.perform(post("/api/items/bulk/update")
                        .header("Idempotency-Key", "idem-expired")
                        .header("X-Correlation-ID", "corr-410")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"proposalId\":\"" + expiredId + "\"}"))
                .andExpect(status().isGone())
                .andExpect(header().string("X-Correlation-ID", "corr-410"))
                .andExpect(jsonPath("$.errors[0].code").value("BULK_PROPOSAL_EXPIRED"));

        // 422 Unprocessable Entity (disallowed/unknown change field on evaluation)
        mockMvc.perform(post("/api/items/bulk/update/evaluation")
                        .header("X-Correlation-ID", "corr-422")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "executionMode": "SYNC",
                                  "selection": {
                                    "mode": "EXPLICIT",
                                    "targets": [ { "id": "1", "expectedVersion": "v1" } ]
                                  },
                                  "changes": [ { "field": "unknownField", "operator": "SET", "value": "X" } ]
                                }
                                """))
                .andExpect(status().isUnprocessableEntity())
                .andExpect(header().string("X-Correlation-ID", "corr-422"))
                .andExpect(jsonPath("$.errors[0].correlationId").value("corr-422"));

        // 409 Conflict (BLOCKED proposal confirmation)
        MvcResult blockedEval = mockMvc.perform(post("/api/items/bulk/update/evaluation")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "executionMode": "SYNC",
                                  "selection": {
                                    "mode": "EXPLICIT",
                                    "targets": [ { "id": "1", "expectedVersion": "wrong-ver" } ]
                                  },
                                  "changes": [ { "field": "status", "operator": "SET", "value": "APPROVED" } ]
                                }
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("BLOCKED"))
                .andReturn();
        String blockedId = mapper.readTree(blockedEval.getResponse().getContentAsString())
                .path("data").path("proposalId").asText();

        mockMvc.perform(post("/api/items/bulk/update")
                        .header("Idempotency-Key", "idem-blocked")
                        .header("X-Correlation-ID", "corr-blocked")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"proposalId\":\"" + blockedId + "\"}"))
                .andExpect(status().isConflict())
                .andExpect(header().string("X-Correlation-ID", "corr-blocked"))
                .andExpect(jsonPath("$.errors[0].code").value("BULK_PROPOSAL_BLOCKED"));

        // 429 Too Many Requests (concurrency quota exhausted)
        fixture.seedRunningExecution();
        fixture.properties.setMaxConcurrentPerTenant(1);
        mockMvc.perform(post("/api/items/bulk/update")
                        .header("Idempotency-Key", "idem-quota")
                        .header("X-Correlation-ID", "corr-429")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"proposalId\":\"" + proposal2 + "\"}"))
                .andExpect(status().isTooManyRequests())
                .andExpect(header().string("X-Correlation-ID", "corr-429"))
                .andExpect(jsonPath("$.errors[0].code").value("BULK_CONCURRENCY_LIMIT"));
    }

    @Test
    void duplicateDraftBulkControllerPublishesCleanBindingsAndBothEndpointFamilies() throws Exception {
        RequestMappingHandlerMapping mvc = ctx.getBean(RequestMappingHandlerMapping.class);
        BulkResourceOperationBindings bindings = BulkResourceOperationBindings.from(mvc);
        assertThat(bindings.diagnostics()).isEmpty();
        assertThat(bindings.bulkOperations())
                .extracting(org.praxisplatform.uischema.bulk.BulkOperationBinding::resourceKey)
                .contains("hr.draft-items");

        MvcResult evalRes = mockMvc.perform(post("/api/draft-items/bulk/update/evaluation")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "executionMode": "SYNC",
                                  "selection": {
                                    "mode": "EXPLICIT",
                                    "targets": [ { "id": "1", "expectedVersion": "v1" } ]
                                  },
                                  "changes": [ { "field": "status", "operator": "SET", "value": "DRAFTED" } ]
                                }
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("READY"))
                .andReturn();
        String proposalId = mapper.readTree(evalRes.getResponse().getContentAsString())
                .path("data").path("proposalId").asText();

        mockMvc.perform(post("/api/draft-items/bulk/update")
                        .header("Idempotency-Key", "draft-idem-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"proposalId\":\"" + proposalId + "\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("COMPLETED"));

        mockMvc.perform(post("/api/draft-items/1/duplicate-draft"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("success"))
                .andExpect(jsonPath("$.data.status").value("COPY_OF_1"));
    }

    @Test
    void pageSizeFallbackMaxTargetsOverrideMissingIdempotencyKeyAndCorrelationTruncation() throws Exception {
        // 1. default-page-size is used when client omits ?size
        int originalPageSize = fixture.properties.getDefaultPageSize();
        int originalMaxTargets = fixture.properties.getDefaultMaxTargets();
        try {
            fixture.properties.setDefaultPageSize(1);
            String evalBody = """
                    {
                      "executionMode": "SYNC",
                      "selection": {
                        "mode": "EXPLICIT",
                        "targets": [
                          { "id": "1", "expectedVersion": "v1" },
                          { "id": "2", "expectedVersion": "v1" }
                        ]
                      },
                      "changes": [
                        { "field": "status", "operator": "SET", "value": "APPROVED" }
                      ]
                    }
                    """;

            // Per-operation maxTargets override (5) beats lower global defaultMaxTargets (1) over HTTP
            fixture.properties.setDefaultMaxTargets(1);
            var override = new PraxisBulkProperties.OperationOverride();
            override.setMaxTargets(5);
            fixture.properties.getOperations().put("hr.items.bulk.update", override);

            MvcResult evalRes = mockMvc.perform(post("/api/items/bulk/update/evaluation")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(evalBody))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.data.status").value("READY"))
                    .andExpect(jsonPath("$.data.totals.targetCount").value(2))
                    .andReturn();
            String proposalId = mapper.readTree(evalRes.getResponse().getContentAsString())
                    .path("data").path("proposalId").asText();

            mockMvc.perform(get("/api/items/bulk/proposals/{id}/results", proposalId))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.data.content", hasSize(1)))
                    .andExpect(jsonPath("$.data.size").value(1))
                    .andExpect(jsonPath("$._links.next.href").exists());

            // 2. Missing Idempotency-Key header returns canonical 400 BULK_IDEMPOTENCY_KEY_REQUIRED
            String tooLongCorr = "corr-" + "a".repeat(200);
            MvcResult missingKeyRes = mockMvc.perform(post("/api/items/bulk/update")
                            .header("X-Correlation-ID", tooLongCorr)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"proposalId\":\"" + proposalId + "\"}"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.errors[0].code").value("BULK_IDEMPOTENCY_KEY_REQUIRED"))
                    .andReturn();
            String echoedCorr = missingKeyRes.getResponse().getHeader("X-Correlation-ID");
            assertThat(echoedCorr).hasSize(128).isEqualTo(tooLongCorr.substring(0, 128));
            assertThat(mapper.readTree(missingKeyRes.getResponse().getContentAsString())
                    .path("errors").get(0).path("correlationId").asText())
                    .isEqualTo(echoedCorr);

            // 3. Invalid ?size=-5 or ?size=0 returns canonical 400 BULK_INVALID_PAGE_SIZE, and blank ?after= is omitted from self link
            mockMvc.perform(get("/api/items/bulk/proposals/{id}/results", proposalId)
                            .param("size", "-5"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.errors[0].code").value("BULK_INVALID_PAGE_SIZE"));

            MvcResult blankAfterRes = mockMvc.perform(get("/api/items/bulk/proposals/{id}/results", proposalId)
                            .param("size", "1")
                            .param("after", "   "))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$._links.self.href").value(containsString("size=1")))
                    .andReturn();
            String selfHref = mapper.readTree(blankAfterRes.getResponse().getContentAsString())
                    .path("_links").path("self").path("href").asText();
            assertThat(selfHref).doesNotContain("after=");

            // 4. BulkExceptionHandler sanitizes errorCode URI segment and prevents metadata overwrite of canonical problem properties
            BulkExceptionHandler handler = ctx.getBean(BulkExceptionHandler.class);
            var req = new org.springframework.web.context.request.ServletWebRequest(
                    new org.springframework.mock.web.MockHttpServletRequest("GET", "/api/items/bulk"));
            var response = handler.handleBulkExecutionException(
                    new BulkExecutionException(
                            org.springframework.http.HttpStatus.CONFLICT,
                            "MY ERROR?x#1",
                            "Conflict details",
                            null,
                            Map.of("status", 999, "code", "HIJACKED", "safeKey", "ok"),
                            null),
                    req);
            var problem = response.getBody().getErrors().getFirst();
            assertThat(problem.getType().toString()).isEqualTo("https://praxisplatform.org/probs/bulk/my-error-x-1");
            assertThat(problem.getCode()).isEqualTo("MY ERROR?x#1");
            assertThat(problem.getStatus()).isEqualTo(409);
            assertThat(problem.getProperties()).containsEntry("safeKey", "ok");
        } finally {
            fixture.properties.setDefaultPageSize(originalPageSize);
            fixture.properties.setDefaultMaxTargets(originalMaxTargets);
            fixture.properties.getOperations().remove("hr.items.bulk.update");
        }
    }

    @Test
    void evaluateRejectsOversizedHttpPayloadAtWebBoundaryViaContentLength() throws Exception {
        int originalMaxBytes = fixture.properties.getMaxRequestBytes();
        try {
            fixture.properties.setMaxRequestBytes(1024);
            String smallJson = """
                    {
                      "executionMode": "SYNC",
                      "selection": {
                        "mode": "EXPLICIT",
                        "targets": [ { "id": "1", "expectedVersion": "v1" } ]
                      },
                      "changes": [
                        { "field": "status", "operator": "SET", "value": "APPROVED" }
                      ]
                    }
                    """;
            // Pad whitespace so serialized AST stays ~150 bytes while HTTP Content-Length exceeds 1024 bytes.
            byte[] oversizedBytes = (smallJson + " ".repeat(1400)).getBytes(java.nio.charset.StandardCharsets.UTF_8);

            mockMvc.perform(post("/api/items/bulk/update/evaluation")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(oversizedBytes))
                    .andExpect(status().isUnprocessableEntity())
                    .andExpect(jsonPath("$.errors[0].code").value("BULK_REQUEST_TOO_LARGE"));
        } finally {
            fixture.properties.setMaxRequestBytes(originalMaxBytes);
        }
    }

    @Configuration
    @EnableWebMvc
    static class TestMvcConfig implements WebMvcConfigurer {

        @Override
        public void configureMessageConverters(List<HttpMessageConverter<?>> converters) {
            converters.addFirst(new MappingJackson2HttpMessageConverter(objectMapper()));
        }

        @Bean
        ObjectMapper objectMapper() {
            return new ObjectMapper()
                    .findAndRegisterModules()
                    .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        }

        @Bean
        WebFixture webFixture(ObjectMapper mapper) throws Exception {
            return new WebFixture(mapper);
        }

        @Bean
        BulkOperationEngine bulkOperationEngine(WebFixture fixture) {
            return fixture.engine;
        }

        @Bean
        BulkTenantScopeResolver bulkTenantScopeResolver(WebFixture fixture) {
            return fixture.tenantResolver;
        }

        @Bean
        PraxisBulkProperties praxisBulkProperties(WebFixture fixture) {
            return fixture.properties;
        }

        @Bean
        ActionDefinitionRegistry actionDefinitionRegistry(WebFixture fixture) {
            return fixture.actionRegistry;
        }

        @Bean
        BulkExceptionHandler bulkExceptionHandler() {
            return new BulkExceptionHandler();
        }

        @Bean
        CapabilityService capabilityService() {
            CapabilityService caps = mock(CapabilityService.class);
            when(caps.collectionOperationAvailability(anyString(), anyString(), anyString()))
                    .thenReturn(AvailabilityDecision.allowAll());
            when(caps.itemOperationAvailability(anyString(), anyString(), anyString(), any()))
                    .thenReturn(AvailabilityDecision.allowAll());
            return caps;
        }
    }

    public static class ItemDto {
        public Long id;
        public String status;
    }

    public static class ItemFilter implements GenericFilterDTO {}

    public static class ItemCreateDto {
        public String status;
    }

    public static class ItemUpdateDto {
        @BulkEditable(allowClear = true)
        public String status;
    }

    public record ApproveParams(String reason) {}

    @RestController
    @ApiGroup("hr")
    @ApiResource(value = "/api/items", resourceKey = "hr.items")
    @BulkResourceOperations(updateSourceOperationId = "hr.items.update")
    static class ItemsController
            extends AbstractBulkResourceController<ItemDto, Long, ItemFilter, ItemCreateDto, ItemUpdateDto> {

        private final BaseResourceService<ItemDto, Long, ItemFilter, ItemCreateDto, ItemUpdateDto> service;

        @SuppressWarnings("unchecked")
        ItemsController() {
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
                @RequestBody BulkCommandEvaluationRequest<ApproveParams, String, ItemFilter> request
        ) {
            return evaluateBulkDomainCommand("approveSelected", request);
        }

        @PostMapping("/actions/bulk-approve")
        @BulkOperation(
                mode = BulkMode.DOMAIN_COMMAND,
                evaluationOperationId = "hr.items.bulk-approve.evaluate",
                atomicity = ActionCollectionAtomicity.PER_ITEM
        )
        @WorkflowAction(
                id = "approveSelected",
                title = "Approve selected",
                scope = ActionScope.COLLECTION,
                atomicity = ActionCollectionAtomicity.PER_ITEM
        )
        @Operation(operationId = "hr.items.bulk-approve")
        public ResponseEntity<RestApiResponse<BulkExecution>> confirmApprove(
                @RequestBody BulkConfirmationRequest request,
                @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey
        ) {
            return confirmBulkDomainCommand("approveSelected", request, idempotencyKey);
        }
    }

    public static class DraftDto {
        public String status;
    }

    @RestController
    @ApiGroup("hr")
    @ApiResource(value = "/api/draft-items", resourceKey = "hr.draft-items")
    @BulkResourceOperations(updateSourceOperationId = "hr.draft-items.update")
    static class DraftItemsController extends AbstractBulkDuplicateDraftResourceController<
            ItemDto, Long, ItemFilter, ItemCreateDto, ItemUpdateDto, DraftDto> {

        private final DuplicateDraftResourceService<ItemDto, Long, ItemFilter, ItemCreateDto, ItemUpdateDto, DraftDto> service;

        @SuppressWarnings("unchecked")
        DraftItemsController() {
            this.service = mock(DuplicateDraftResourceService.class);
            when(service.getIdFieldName()).thenReturn("id");
            when(service.getStructuralCapabilities()).thenReturn(ResourceStructuralCapabilities.unsupported());
            when(service.supportsDuplicateDraft()).thenReturn(true);
            DraftDto copy = new DraftDto();
            copy.status = "COPY_OF_1";
            when(service.duplicateDraft(1L)).thenReturn(copy);
        }

        @Override
        protected DuplicateDraftResourceService<ItemDto, Long, ItemFilter, ItemCreateDto, ItemUpdateDto, DraftDto> getService() {
            return service;
        }

        @Override
        protected Long getResponseId(ItemDto dto) {
            return dto == null ? null : dto.id;
        }

        @Override
        @PutMapping("/{id}")
        @BulkResourceOperation(BulkResourceOperation.Role.UPDATE_SOURCE)
        @Operation(operationId = "hr.draft-items.update")
        public ResponseEntity<RestApiResponse<ItemDto>> update(
                @PathVariable Long id,
                @Valid @RequestBody ItemUpdateDto dto
        ) {
            return ResponseEntity.ok(RestApiResponse.success(new ItemDto(), null));
        }
    }

    static final class WebFixture {
        final ObjectMapper mapper;
        final PraxisBulkProperties properties = new PraxisBulkProperties();
        final InMemoryBulkStore store = new InMemoryBulkStore();
        final Map<Object, String[]> items = new LinkedHashMap<>();
        RuntimeException evaluationFailure;
        String actor = "alice";
        final BulkTenantScopeResolver tenantResolver;
        final ActionDefinitionRegistry actionRegistry;
        final DefaultBulkOperationEngine engine;

        @SuppressWarnings({"unchecked", "rawtypes"})
        WebFixture(ObjectMapper mapper) throws Exception {
            this.mapper = mapper;
            items.put(1L, new String[] {"v1", "PENDING"});
            items.put(2L, new String[] {"v1", "PENDING"});

            this.tenantResolver = new BulkTenantScopeResolver() {
                @Override public String currentTenantScope() { return "tenant-a"; }
                @Override public String currentActor() { return actor; }
            };

            ObjectNode schema = (ObjectNode) mapper.readTree("""
                    { "type": "object", "properties": { "status": { "type": ["string", "null"] } } }
                    """);
            BulkEditableFields editable = BulkEditableFields.compile(
                    mapper, mapper.constructType(ItemUpdateDto.class), schema, io.swagger.v3.oas.models.SpecVersion.V31, Set.of());

            BulkDomainResourceAdapter<Object, Map<String, Object>> adapter = new BulkDomainResourceAdapter<>() {
                @Override
                public Map<String, Object> readFilter(JsonNode node) {
                    return Map.of();
                }

                @Override
                public List<Object> selectBulkIdentities(
                        Map<String, Object> filter, Collection<Object> included, Collection<Object> excluded, int max) {
                    return included != null ? List.copyOf(included) : List.copyOf(items.keySet());
                }

                @Override
                public String currentVersion(Object id) {
                    return items.get(id)[0];
                }

                @Override
                public Candidate evaluate(
                        Object id, String expectedVersion, List<BulkFieldChange> changes,
                        ResourceMutationContext context, BulkEditableFields fields) {
                    if (evaluationFailure != null) {
                        throw evaluationFailure;
                    }
                    String[] state = items.get(id);
                    if (state == null || !state[0].equals(expectedVersion)) {
                        throw new IllegalStateException("Stale or missing version");
                    }
                    ObjectNode plan = mapper.createObjectNode();
                    changes.forEach(c -> plan.set(c.field(), c.value() == null ? mapper.nullNode() : c.value()));
                    return new Candidate(state[0], mapper.createObjectNode().put("id", id.toString()), plan);
                }

                @Override
                public void update(
                        Object id, String expectedVersion, JsonNode plan, ResourceMutationContext context) {
                    String[] state = items.get(id);
                    if (state == null || !state[0].equals(expectedVersion)) {
                        throw new IllegalStateException("Stale version on apply");
                    }
                    state[0] = "v2";
                    if (plan.has("status")) {
                        state[1] = plan.get("status").isNull() ? null : plan.get("status").asText();
                    }
                }
            };

            BulkDomainCommandAdapter<Object> approveCmd = new BulkDomainCommandAdapter<>() {
                @Override
                public BulkDomainResourceAdapter.Candidate evaluate(Object id, String expectedVersion, JsonNode params) {
                    String[] state = items.get(id);
                    if (state == null || !state[0].equals(expectedVersion)) {
                        throw new IllegalStateException("Stale version");
                    }
                    return new BulkDomainResourceAdapter.Candidate(
                            state[0], mapper.createObjectNode().put("id", id.toString()), params);
                }

                @Override
                public void execute(Object id, String expectedVersion, JsonNode evaluated) {
                    items.get(id)[0] = "v3";
                }
            };

            BulkResourceBinding<?, ?> binding = new BulkResourceBinding<>(
                    "hr.items",
                    (BulkDomainResourceAdapter) adapter,
                    BulkIdentityCodecs.longs(),
                    editable,
                    Map.of("hr.items.bulk-approve", (BulkDomainCommandAdapter) approveCmd)
            );
            BulkResourceBinding<?, ?> draftBinding = new BulkResourceBinding<>(
                    "hr.draft-items",
                    (BulkDomainResourceAdapter) adapter,
                    BulkIdentityCodecs.longs(),
                    editable,
                    Map.of()
            );

            ActionDefinition approveDef = new ActionDefinition(
                    "approveSelected",
                    "hr.items",
                    "/api/items",
                    "hr",
                    ActionScope.COLLECTION,
                    "Approve selected",
                    "",
                    new CanonicalOperationRef("hr", "hr.items.bulk-approve", "/api/items/actions/bulk-approve", "POST"),
                    new CanonicalSchemaRef("req", "request", "/schemas/filtered"),
                    new CanonicalSchemaRef("resp", "response", "/schemas/filtered"),
                    1,
                    "Approved",
                    List.of(),
                    List.of(),
                    List.of(),
                    ActionExecutionContract.defaults(ActionScope.COLLECTION),
                    null,
                    null
            );
            this.actionRegistry = new ActionDefinitionRegistry() {
                @Override public List<ActionDefinition> findByResourceKey(String resourceKey) {
                    return "hr.items".equals(resourceKey) ? List.of(approveDef) : List.of();
                }
                @Override public List<ActionDefinition> findByGroup(String group) {
                    return List.of(approveDef);
                }
            };

            AbstractPlatformTransactionManager txManager = new AbstractPlatformTransactionManager() {
                @Override protected Object doGetTransaction() throws TransactionException { return new Object(); }
                @Override protected void doBegin(Object transaction, TransactionDefinition def) {}
                @Override protected void doCommit(DefaultTransactionStatus status) {}
                @Override protected void doRollback(DefaultTransactionStatus status) {}
            };

            DefaultBulkDiagnosticTranslator translator = new DefaultBulkDiagnosticTranslator();
            DefaultBulkAuthorizationGuard guard = new DefaultBulkAuthorizationGuard();
            SpringSyncBulkExecutor syncExecutor = new SpringSyncBulkExecutor(
                    txManager, store, store, guard, translator, properties);

            this.engine = new DefaultBulkOperationEngine(
                    store,
                    store,
                    key -> {
                        if ("hr.items".equals(key)) {
                            return Optional.of(binding);
                        }
                        if ("hr.draft-items".equals(key)) {
                            return Optional.of(draftBinding);
                        }
                        return Optional.empty();
                    },
                    tenantResolver,
                    guard,
                    new DefaultBulkIntentRedactor(mapper),
                    translator,
                    List.of(syncExecutor),
                    txManager,
                    properties,
                    mapper,
                    event -> {},
                    org.praxisplatform.bulk.engine.BulkMetricsRecorder.NOOP
            );
        }

        UUID seedExpiredProposal() {
            UUID id = UUID.randomUUID();
            Instant now = Instant.now();
            store.saveProposal(
                    new StoredBulkProposal(
                            id,
                            "tenant-a",
                            "hr.items",
                            "hr.items.bulk.update",
                            new CanonicalOperationRef("hr", "hr.items.bulk.update", "/api/items/bulk/update", "POST"),
                            BulkMode.UNIFORM_UPDATE,
                            BulkExecutionMode.SYNC,
                            ActionCollectionAtomicity.PER_ITEM,
                            BulkProposalStatus.READY,
                            actor,
                            null,
                            1,
                            new BulkProposalTotals(1, 1, 1, 0),
                            mapper.createObjectNode(),
                            mapper.createObjectNode(),
                            List.of(),
                            List.of(),
                            now.minusSeconds(120),
                            now.minusSeconds(10),
                            null
                    ),
                    List.of(new StoredBulkProposalItem(
                            id, 0, "1", WireIdType.STRING, "v1", BulkProposalItemResult.Decision.EXECUTABLE,
                            mapper.createObjectNode(), null, List.of()))
            );
            return id;
        }

        UUID seedRunningExecution() {
            UUID proposalId = UUID.randomUUID();
            Instant now = Instant.now();
            store.saveProposal(
                    new StoredBulkProposal(
                            proposalId,
                            "tenant-a",
                            "hr.items",
                            "hr.items.bulk.update",
                            new CanonicalOperationRef("hr", "hr.items.bulk.update", "/api/items/bulk/update", "POST"),
                            BulkMode.UNIFORM_UPDATE,
                            BulkExecutionMode.SYNC,
                            ActionCollectionAtomicity.PER_ITEM,
                            BulkProposalStatus.READY,
                            actor,
                            null,
                            1,
                            new BulkProposalTotals(1, 1, 1, 0),
                            mapper.createObjectNode(),
                            mapper.createObjectNode(),
                            List.of(),
                            List.of(),
                            now.minusSeconds(5),
                            now.plusSeconds(600),
                            null
                    ),
                    List.of()
            );
            var reservation = store.reserveConfirmation(
                    "tenant-a",
                    "hr.items",
                    "hr.items.bulk.update",
                    proposalId,
                    "seed-running-" + proposalId,
                    actor,
                    null,
                    "pod-1",
                    now.plusSeconds(300),
                    0,
                    0,
                    now
            );
            return ((org.praxisplatform.bulk.spi.BulkExecutionStore.ConfirmReservation.Reserved) reservation)
                    .execution().executionId();
        }
    }

    private static final class DefaultBulkAuthorizationGuard implements BulkAuthorizationGuard {}
}
