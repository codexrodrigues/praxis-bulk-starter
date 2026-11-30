package org.praxisplatform.bulk.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import io.swagger.v3.oas.annotations.Operation;
import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.bulk.api.BulkOperationEngine;
import org.praxisplatform.bulk.autoconfig.PraxisBulkProperties;
import org.praxisplatform.bulk.spi.BulkTenantScopeResolver;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.annotation.ApiGroup;
import org.praxisplatform.uischema.annotation.ApiResource;
import org.praxisplatform.uischema.annotation.BulkOperation;
import org.praxisplatform.uischema.bulk.BulkChangeOperator;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkExecutionStatus;
import org.praxisplatform.uischema.bulk.BulkExecutionTotals;
import org.praxisplatform.uischema.bulk.BulkFieldChange;
import org.praxisplatform.uischema.bulk.BulkItemResult;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposal;
import org.praxisplatform.uischema.bulk.BulkProposalStatus;
import org.praxisplatform.uischema.bulk.BulkProposalTotals;
import org.praxisplatform.uischema.bulk.BulkResourceOperation;
import org.praxisplatform.uischema.bulk.BulkResourceOperations;
import org.praxisplatform.uischema.bulk.BulkSelection;
import org.praxisplatform.uischema.bulk.BulkSelectionMode;
import org.praxisplatform.uischema.bulk.BulkTarget;
import org.praxisplatform.uischema.bulk.BulkUniformEvaluationRequest;
import org.praxisplatform.uischema.dto.CursorPage;
import org.praxisplatform.uischema.filter.dto.GenericFilterDTO;
import org.praxisplatform.uischema.openapi.BatchCanonicalOperationResolver;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;
import org.praxisplatform.uischema.openapi.CanonicalOperationResolver;
import org.praxisplatform.uischema.openapi.OpenApiDocumentService;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

class BulkControllerSupportOperationResolutionTest {

    @RestController
    @ApiResource(value = "/api/sample", resourceKey = "sample.items")
    @ApiGroup("mega")
    @BulkResourceOperations(
            proposalOperationId = "sample.bulk.proposal",
            proposalResultsOperationId = "sample.bulk.proposal-results",
            executionOperationId = "sample.bulk.execution",
            executionResultsOperationId = "sample.bulk.results",
            cancelOperationId = "sample.bulk.cancel",
            updateSourceOperationId = "updateSampleItem"
    )
    static class SampleBulkController {

        @PostMapping("/bulk/update/evaluation")
        @Operation(operationId = "sample.bulk.update.eval")
        @BulkResourceOperation(BulkResourceOperation.Role.UNIFORM_EVALUATION)
        public void eval() { }

        @PostMapping("/bulk/update")
        @Operation(operationId = "sample.bulk.update")
        @BulkResourceOperation(BulkResourceOperation.Role.UNIFORM_CONFIRMATION)
        @BulkOperation(
                mode = BulkMode.UNIFORM_UPDATE,
                evaluationOperationId = "sample.bulk.update.eval",
                atomicity = ActionCollectionAtomicity.PER_ITEM
        )
        public void confirm() { }

        @GetMapping("/bulk/proposals/{proposalId}")
        @Operation(operationId = "sample.bulk.proposal")
        @BulkResourceOperation(BulkResourceOperation.Role.PROPOSAL)
        public void proposal(@PathVariable UUID proposalId) { }

        @GetMapping("/bulk/proposals/{proposalId}/results")
        @Operation(operationId = "sample.bulk.proposal-results")
        @BulkResourceOperation(BulkResourceOperation.Role.PROPOSAL_RESULTS)
        public void proposalResults(@PathVariable UUID proposalId) { }

        @GetMapping("/bulk/executions/{executionId}")
        @Operation(operationId = "sample.bulk.execution")
        @BulkResourceOperation(BulkResourceOperation.Role.EXECUTION)
        public void execution(@PathVariable UUID executionId) { }

        @GetMapping("/bulk/executions/{executionId}/results")
        @Operation(operationId = "sample.bulk.results")
        @BulkResourceOperation(BulkResourceOperation.Role.EXECUTION_RESULTS)
        public void executionResults(@PathVariable UUID executionId) { }

        @PostMapping("/bulk/executions/{executionId}/cancel")
        @Operation(operationId = "sample.bulk.cancel")
        @BulkResourceOperation(BulkResourceOperation.Role.CANCEL)
        public void cancel(@PathVariable UUID executionId) { }
    }

    static class SampleFilter implements GenericFilterDTO { }

    @BeforeEach
    void bindServletRequest() {
        RequestContextHolder.setRequestAttributes(
                new ServletRequestAttributes(new MockHttpServletRequest()));
    }

    @AfterEach
    void resetServletRequest() {
        RequestContextHolder.resetRequestAttributes();
    }

    private static BulkTenantScopeResolver stubTenantResolver() {
        return new BulkTenantScopeResolver() {
            @Override
            public String currentTenantScope() {
                return "rio";
            }

            @Override
            public String currentActor() {
                return "rio.analista";
            }
        };
    }

    @Test
    @SuppressWarnings("unchecked")
    void batchResolverUsesScopedResolutionAndNeverBypassesWithMvcOnlyLookup() {
        SampleBulkController controller = new SampleBulkController();
        BatchCanonicalOperationResolver batchResolver = mock(BatchCanonicalOperationResolver.class);
        when(batchResolver.resolveByOperationIdsForScope(anyCollection(), isNull())).thenAnswer(inv -> {
            Collection<String> ids = inv.getArgument(0);
            Map<String, CanonicalOperationRef> out = new LinkedHashMap<>();
            for (String id : ids) {
                out.put(id, new CanonicalOperationRef(
                        "api-sample", id, "/api/sample/resolved/" + id, "GET"));
            }
            return out;
        });

        OpenApiDocumentService docs = mock(OpenApiDocumentService.class);
        when(docs.withSchemaCacheReadLock(any(Supplier.class)))
                .thenAnswer(inv -> ((Supplier<?>) inv.getArgument(0)).get());

        BulkOperationEngine engine = mock(BulkOperationEngine.class);
        UUID proposalUuid = UUID.randomUUID();
        UUID executionUuid = UUID.randomUUID();
        Instant now = Instant.now();
        BulkProposal proposal = sampleProposal(proposalUuid, now);
        BulkExecution execution = sampleExecution(executionUuid, proposalUuid, now);
        CursorPage<BulkItemResult<Object>> page = new CursorPage<>(List.of(), null, null, 50);

        when(engine.getProposal(anyString(), any(UUID.class))).thenReturn(proposal);
        when(engine.getExecution(anyString(), any(UUID.class))).thenReturn(execution);
        when(engine.getExecutionResults(anyString(), any(UUID.class), anyInt(), any())).thenReturn(page);

        PraxisBulkProperties props = new PraxisBulkProperties();
        props.setEnabled(true);

        var proposalOut = BulkControllerSupport.getProposal(controller, engine, batchResolver, docs, props, proposalUuid);
        assertThat(proposalOut.links().getRequiredLink("self").getHref())
                .contains("/api/sample/resolved/sample.bulk.proposal");

        var executionOut = BulkControllerSupport.getExecution(controller, engine, batchResolver, docs, props, executionUuid);
        assertThat(executionOut.links().getRequiredLink("self").getHref())
                .contains("/api/sample/resolved/sample.bulk.execution");

        var resultsOut = BulkControllerSupport.getExecutionResults(
                controller, engine, batchResolver, docs, props, executionUuid, 50, null);
        assertThat(resultsOut.links().getRequiredLink("self").getHref())
                .contains("/api/sample/resolved/sample.bulk.results");

        verify(batchResolver, never()).resolveMvcOperationsByIds(anyCollection());
    }

    @Test
    @SuppressWarnings("unchecked")
    void readLinkResolutionRejectsNonGetOperations() {
        SampleBulkController controller = new SampleBulkController();
        BatchCanonicalOperationResolver batchResolver = mock(BatchCanonicalOperationResolver.class);
        when(batchResolver.resolveByOperationIdsForScope(anyCollection(), isNull())).thenReturn(Map.of(
                "sample.bulk.proposal",
                new CanonicalOperationRef("api-sample", "sample.bulk.proposal", "/api/sample/bulk/proposals/{proposalId}", "POST"),
                "sample.bulk.proposal-results",
                new CanonicalOperationRef("api-sample", "sample.bulk.proposal-results", "/api/sample/bulk/proposals/{proposalId}/results", "GET")
        ));

        OpenApiDocumentService docs = mock(OpenApiDocumentService.class);
        when(docs.withSchemaCacheReadLock(any(Supplier.class)))
                .thenAnswer(inv -> ((Supplier<?>) inv.getArgument(0)).get());

        BulkOperationEngine engine = mock(BulkOperationEngine.class);
        UUID proposalUuid = UUID.randomUUID();
        when(engine.getProposal(anyString(), any(UUID.class))).thenReturn(sampleProposal(proposalUuid, Instant.now()));

        PraxisBulkProperties props = new PraxisBulkProperties();
        props.setEnabled(true);

        IllegalStateException ex = assertThrows(IllegalStateException.class,
                () -> BulkControllerSupport.getProposal(controller, engine, batchResolver, docs, props, proposalUuid));
        assertThat(ex.getMessage()).contains("GET").contains("sample.bulk.proposal");
    }

    @Test
    @SuppressWarnings("unchecked")
    void fallbackGroupUsesCanonicalResolveGroupInsteadOfAggregatedApiGroup() {
        SampleBulkController controller = new SampleBulkController();
        CanonicalOperationResolver resolver = mock(CanonicalOperationResolver.class);
        when(resolver.resolveByOperationId(anyString())).thenReturn(Optional.empty());
        when(resolver.resolveGroup("/api/sample")).thenReturn("api-sample");

        OpenApiDocumentService docs = mock(OpenApiDocumentService.class);
        when(docs.withSchemaCacheReadLock(any(Supplier.class)))
                .thenAnswer(inv -> ((Supplier<?>) inv.getArgument(0)).get());

        BulkOperationEngine engine = mock(BulkOperationEngine.class);
        UUID proposalUuid = UUID.randomUUID();
        ArgumentCaptor<BulkOperationContext> contextCaptor = ArgumentCaptor.forClass(BulkOperationContext.class);
        when(engine.evaluateUniform(contextCaptor.capture(), any()))
                .thenReturn(sampleProposal(proposalUuid, Instant.now()));

        PraxisBulkProperties props = new PraxisBulkProperties();
        props.setEnabled(true);

        var evalReq = new BulkUniformEvaluationRequest<>(
                BulkExecutionMode.SYNC,
                new BulkSelection<String, SampleFilter>(
                        BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("1", "\"v1\"")), null, null),
                List.of(new BulkFieldChange("descricao", BulkChangeOperator.SET,
                        JsonNodeFactory.instance.textNode("Novo"))));

        BulkControllerSupport.evaluateUniform(
                controller, engine, resolver, docs, stubTenantResolver(), props, evalReq);

        assertThat(contextCaptor.getValue().operationRef().group())
                .isEqualTo("api-sample")
                .isNotEqualTo("mega");
        verify(resolver, atLeastOnce()).resolveGroup("/api/sample");
    }

    private static BulkProposal sampleProposal(UUID proposalUuid, Instant now) {
        return new BulkProposal(
                proposalUuid.toString(),
                new CanonicalOperationRef("api-sample", "sample.bulk.update", "/api/sample/bulk/update", "POST"),
                BulkMode.UNIFORM_UPDATE,
                BulkExecutionMode.SYNC,
                ActionCollectionAtomicity.PER_ITEM,
                BulkProposalStatus.READY,
                now,
                now.plusSeconds(60),
                new BulkProposalTotals(1, 1, 1, 0),
                JsonNodeFactory.instance.objectNode(),
                List.of(),
                List.of()
        );
    }

    private static BulkExecution sampleExecution(UUID executionUuid, UUID proposalUuid, Instant now) {
        return new BulkExecution(
                executionUuid.toString(),
                proposalUuid.toString(),
                new CanonicalOperationRef("api-sample", "sample.bulk.update", "/api/sample/bulk/update", "POST"),
                BulkMode.UNIFORM_UPDATE,
                BulkExecutionMode.SYNC,
                ActionCollectionAtomicity.PER_ITEM,
                BulkExecutionStatus.COMPLETED,
                now,
                now,
                now,
                new BulkExecutionTotals(1, 0, 1, 0, 0, 0, 0, 0, 0),
                List.of()
        );
    }
}
