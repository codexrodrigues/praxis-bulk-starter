package org.praxisplatform.bulk.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.praxisplatform.bulk.api.BulkExecutionCompletedEvent;
import org.praxisplatform.bulk.api.BulkExecutionException;
import org.praxisplatform.bulk.api.BulkExecutionStartedEvent;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.bulk.api.BulkProposalEvaluatedEvent;
import org.praxisplatform.bulk.autoconfig.PraxisBulkProperties;
import org.praxisplatform.bulk.model.StoredBulkExecution;
import org.praxisplatform.bulk.model.StoredItemReadView;
import org.praxisplatform.bulk.spi.BulkAtomicCommandHandler;
import org.praxisplatform.bulk.spi.BulkAuthorizationGuard;
import org.praxisplatform.bulk.spi.BulkDiagnosticTranslator;
import org.praxisplatform.bulk.spi.BulkExecutor;
import org.praxisplatform.bulk.spi.BulkResourceBinding;
import org.praxisplatform.bulk.spi.BulkTenantScopeResolver;
import org.praxisplatform.bulk.store.memory.InMemoryBulkStore;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;
import org.praxisplatform.rules.contract.DecisionStage;
import org.praxisplatform.rules.contract.RuleDecision;
import org.praxisplatform.rules.violation.PraxisRuleViolationException;
import org.praxisplatform.rules.violation.SlotViolationDetail;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.bulk.BulkCommandEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkConfirmationRequest;
import org.praxisplatform.uischema.bulk.BulkDomainCommandAdapter;
import org.praxisplatform.uischema.bulk.BulkDomainResourceAdapter;
import org.praxisplatform.uischema.annotation.BulkEditable;
import org.praxisplatform.uischema.bulk.BulkEditableFields;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkExecutionStatus;
import org.praxisplatform.uischema.bulk.BulkExecutionTotals;
import org.praxisplatform.uischema.bulk.BulkFieldChange;
import org.praxisplatform.uischema.bulk.BulkIdentityCodec;
import org.praxisplatform.uischema.bulk.BulkIdentityCodecs;
import org.praxisplatform.uischema.bulk.BulkItemChange;
import org.praxisplatform.uischema.bulk.BulkItemEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkItemResult;
import org.praxisplatform.uischema.bulk.BulkItemStatus;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposal;
import org.praxisplatform.uischema.bulk.BulkProposalItemResult;
import org.praxisplatform.uischema.bulk.BulkProposalStatus;
import org.praxisplatform.uischema.bulk.BulkProposalTotals;
import org.praxisplatform.uischema.bulk.BulkSelection;
import org.praxisplatform.uischema.bulk.BulkSelectionMode;
import org.praxisplatform.uischema.bulk.BulkTarget;
import org.praxisplatform.uischema.bulk.BulkUniformEvaluationRequest;
import org.praxisplatform.uischema.command.ResourceCommandErrorCategory;
import org.praxisplatform.uischema.concurrency.ResourceVersionPreconditionException;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;
import org.praxisplatform.uischema.service.base.ResourceMutationContext;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.server.ResponseStatusException;

@Tag("unit")
class DefaultBulkOperationEngineUnitTest {

    private final ObjectMapper mapper = new ObjectMapper();

    static class UpdateDto {
        @BulkEditable(allowClear = true)
        public String status;
        public String readonlyField;
    }

    private BulkEditableFields sampleEditableFields() throws Exception {
        ObjectNode schema = (ObjectNode) mapper.readTree("""
                {
                  "type": "object",
                  "properties": {
                    "status": { "type": ["string", "null"] },
                    "readonlyField": { "type": "string" }
                  }
                }
                """);
        return BulkEditableFields.compile(
                mapper,
                mapper.constructType(UpdateDto.class),
                schema,
                io.swagger.v3.oas.models.SpecVersion.V31,
                Set.of()
        );
    }

    @Test
    void distinctBulkAndPermissionCodesSurviveItemDiagnosticTranslation() {
        var translator = new DefaultBulkDiagnosticTranslator();
        var context = ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM);
        var unavailable = translator.translate(context, new BulkExecutionException(
                HttpStatus.SERVICE_UNAVAILABLE, "BULK_SELECTION_TIMEOUT", "internal service",
                "internal target", Map.of("private", "internal value"), new IllegalStateException("internal cause")));
        assertThat(unavailable.itemStatus()).isEqualTo(BulkItemStatus.INVALID);
        assertThat(unavailable.message().category()).isEqualTo(ResourceCommandErrorCategory.UNAVAILABLE);
        assertThat(unavailable.message().code()).isEqualTo("BULK_SELECTION_TIMEOUT");
        assertThat(mapper.valueToTree(unavailable.message()).toString()).doesNotContain("internal", "private");

        var denied = translator.translate(context, new ResponseStatusException(HttpStatus.FORBIDDEN, "Not permitted."));
        assertThat(denied.itemStatus()).isEqualTo(BulkItemStatus.DENIED);
        assertThat(denied.message().category()).isEqualTo(ResourceCommandErrorCategory.PERMISSION);
        assertThat(denied.message().code()).isEqualTo("BULK_TARGET_UNAVAILABLE");
        var notFound = translator.translate(context, new ResponseStatusException(HttpStatus.NOT_FOUND, "Absent.",
                new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE)));
        assertThat(notFound.itemStatus()).isEqualTo(BulkItemStatus.INVALID);
        assertThat(notFound.message().category()).isEqualTo(ResourceCommandErrorCategory.NOT_FOUND);
        assertThat(notFound.message().code()).isEqualTo("BULK_TARGET_NOT_FOUND");

        for (var status : List.of(HttpStatus.FORBIDDEN, HttpStatus.NOT_FOUND)) {
            var clientRejection = HttpClientErrorException.create(status, "private rejection", new HttpHeaders(),
                    "private body".getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);
            clientRejection.initCause(clientOutage());
            var translated = translator.translate(context, new IllegalStateException("wrapper", clientRejection));
            assertThat(translated.message().category()).isEqualTo(ResourceCommandErrorCategory.UNEXPECTED_SANITIZED);
            assertThat(translated.message().code()).isEqualTo("BULK_TARGET_INVALID");
            assertThat(mapper.valueToTree(translated.message()).toString()).doesNotContain("private");
        }
    }

    @Test
    void structuredBulkFieldChangeValidationTranslatesWithSanitizedFieldMetadataAndSummarizesUniformProposal() throws Exception {
        var translator = new DefaultBulkDiagnosticTranslator();
        var context = ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM);

        var typeMismatch = new org.praxisplatform.uischema.bulk.BulkFieldChangeValidationException(
                org.praxisplatform.uischema.bulk.BulkFieldChangeValidationException.Reason.INVALID_TYPE,
                "grupoFundamentacaoId",
                "Bulk field 'grupoFundamentacaoId' has an invalid value type.",
                new IllegalArgumentException("Cannot coerce String value (\"[object Object]\") to Long in SecretDto")
        );
        var translated = translator.translate(context, new IllegalStateException("wrapper", typeMismatch));
        assertThat(translated.itemStatus()).isEqualTo(BulkItemStatus.INVALID);
        assertThat(translated.message().category()).isEqualTo(ResourceCommandErrorCategory.VALIDATION);
        assertThat(translated.message().code()).isEqualTo("BULK_FIELD_INVALID_TYPE");
        assertThat(translated.message().message()).isEqualTo("Field 'grupoFundamentacaoId' has an invalid value type.");
        assertThat(translated.message().target()).isNull();
        assertThat(translated.message().metadata()).isEmpty();
        assertThat(mapper.valueToTree(translated.message()).toString()).doesNotContain("SecretDto", "[object Object]");

        // Legacy 1-arg constructor remains sanitized without echoing raw message
        var legacy = translator.translate(context,
                new org.praxisplatform.uischema.bulk.BulkFieldChangeValidationException("private raw message"));
        assertThat(legacy.message().code()).isEqualTo("BULK_TARGET_INVALID");
        assertThat(legacy.message().message()).isEqualTo("Invalid bulk target input.");
        assertThat(legacy.message().metadata()).isEmpty();

        // Uniform evaluation where all blocked items fail with the same BULK_FIELD_* validation surfaces it on proposal.diagnostics
        Fixture f = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        f.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
        f.records.put(2L, new DomainRecord(2L, "v1", "DRAFT", 10));
        BulkResourceBinding<Long, Object> failingBinding = new BulkResourceBinding<>(
                "hr.items",
                new BulkDomainResourceAdapter<Long, Object>() {
                    @Override public Object readFilter(JsonNode filterNode) { return filterNode; }
                    @Override public List<Long> selectBulkIdentities(Object filter, Collection<Long> include, Collection<Long> exclude, int limit) {
                        return List.of(1L, 2L);
                    }
                    @Override public String currentVersion(Long id) { return "v1"; }
                    @Override public Candidate evaluate(Long id, String expectedVersion, List<BulkFieldChange> changes,
                                                        org.praxisplatform.uischema.service.base.ResourceMutationContext ctx,
                                                        BulkEditableFields editableFields) {
                        throw typeMismatch;
                    }
                    @Override public void update(Long id, String expectedVersion, JsonNode plan,
                                                 org.praxisplatform.uischema.service.base.ResourceMutationContext ctx) {}
                },
                (BulkIdentityCodec) BulkIdentityCodecs.longs(),
                sampleEditableFields(),
                Map.of(),
                Map.of()
        );
        SpringSyncBulkExecutor syncExec = new SpringSyncBulkExecutor(
                f.txManager, f.store, f.store, new BulkAuthorizationGuard() {}, translator, f.properties);
        DefaultBulkOperationEngine engine = new DefaultBulkOperationEngine(
                f.store, f.store, key -> Optional.of(failingBinding),
                new BulkTenantScopeResolver() {
                    @Override public String currentTenantScope() { return "default"; }
                    @Override public String currentActor() { return "alice"; }
                },
                new BulkAuthorizationGuard() {},
                new DefaultBulkIntentRedactor(mapper),
                translator,
                List.of(syncExec),
                f.txManager,
                f.properties,
                mapper,
                null,
                BulkMetricsRecorder.NOOP
        );
        BulkProposal proposal = engine.evaluateUniform(
                context,
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                List.of(new BulkTarget<>("1", "v1"), new BulkTarget<>("2", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))
                )
        );
        assertThat(proposal.status()).isEqualTo(BulkProposalStatus.BLOCKED);
        assertThat(proposal.diagnostics()).hasSize(2);
        assertThat(proposal.diagnostics().get(0).code()).isEqualTo("BULK_PROPOSAL_HAS_BLOCKED_TARGETS");
        assertThat(proposal.diagnostics().get(1).code()).isEqualTo("BULK_FIELD_INVALID_TYPE");
        assertThat(proposal.diagnostics().get(1).message())
                .isEqualTo("Field 'grupoFundamentacaoId' has an invalid value type.");

        // Mixed failures (1 field validation + 1 unauthorized target) must NOT promote item details to proposal.diagnostics
        BulkAuthorizationGuard denySecondGuard = new BulkAuthorizationGuard() {
            @Override public boolean isTargetAllowed(BulkOperationContext c, Object targetId) {
                return !Long.valueOf(2L).equals(targetId);
            }
        };
        DefaultBulkOperationEngine mixedEngine = new DefaultBulkOperationEngine(
                f.store, f.store, key -> Optional.of(failingBinding),
                new BulkTenantScopeResolver() {
                    @Override public String currentTenantScope() { return "default"; }
                    @Override public String currentActor() { return "alice"; }
                },
                denySecondGuard,
                new DefaultBulkIntentRedactor(mapper),
                translator,
                List.of(syncExec),
                f.txManager,
                f.properties,
                mapper,
                null,
                BulkMetricsRecorder.NOOP
        );
        BulkProposal mixedProposal = mixedEngine.evaluateUniform(
                context,
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                List.of(new BulkTarget<>("1", "v1"), new BulkTarget<>("2", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))
                )
        );
        assertThat(mixedProposal.status()).isEqualTo(BulkProposalStatus.BLOCKED);
        assertThat(mixedProposal.diagnostics())
                .extracting(org.praxisplatform.uischema.command.ResourceCommandMessage::code)
                .containsExactly("BULK_PROPOSAL_HAS_BLOCKED_TARGETS");
    }

    private static HttpServerErrorException clientOutage() {
        var headers = new HttpHeaders();
        headers.set("X-Policy-Trace", "private header");
        return HttpServerErrorException.create(HttpStatus.SERVICE_UNAVAILABLE, "private reason", headers,
                "private body".getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);
    }

    private static Stream<RuntimeException> policyOutages() {
        return Stream.of(new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "private selection",
                        new AccessDeniedException("private cause")), clientOutage());
    }

    @ParameterizedTest
    @MethodSource("policyOutages")
    void policyOutageDuringTargetAuthorizationBlocksOnlyThatTargetInBothEvaluationForms(RuntimeException outage) throws Exception {
        Fixture f = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        f.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
        f.records.put(2L, new DomainRecord(2L, "v1", "DRAFT", 10));
        f.targetGuardFailures.put(2L, new IllegalStateException("private adapter", outage));
        var uniformContext = ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE,
                ActionCollectionAtomicity.PER_ITEM);
        var itemsContext = ctx("hr.items", "hr.items.bulk.update-items", BulkMode.PER_ITEM_UPDATE,
                ActionCollectionAtomicity.PER_ITEM);
        var request = twoTargetUpdate();
        var uniform = f.engine.evaluateUniform(uniformContext, request);
        var items = f.engine.evaluateItems(itemsContext, new BulkItemEvaluationRequest<>(
                BulkExecutionMode.SYNC, List.of(new BulkItemChange<>("1", "v1", request.changes()),
                new BulkItemChange<>("2", "v1", request.changes()))));
        for (var proposal : List.of(uniform, items)) {
            assertThat(proposal.status()).isEqualTo(BulkProposalStatus.BLOCKED);
            assertThat(proposal.totals().executable()).isEqualTo(1);
            assertThat(proposal.totals().blocked()).isEqualTo(1);
            var results = f.engine.getProposalResults("hr.items", UUID.fromString(proposal.proposalId()), 10, null);
            assertThat(results.content().getFirst().diagnostics()).isEmpty();
            var diagnostic = results.content().get(1).diagnostics().getFirst();
            assertThat(diagnostic.code()).isEqualTo("BULK_UNAVAILABLE");
            assertThat(diagnostic.category()).isEqualTo(ResourceCommandErrorCategory.UNAVAILABLE);
            assertThat(mapper.valueToTree(diagnostic).toString()).doesNotContain("private");
            var context = proposal == uniform ? uniformContext : itemsContext;
            assertThatThrownBy(() -> f.engine.confirm(context, new BulkConfirmationRequest(proposal.proposalId()), "blocked"))
                    .isInstanceOfSatisfying(BulkExecutionException.class, ex ->
                            assertThat(ex.errorCode()).isEqualTo("BULK_PROPOSAL_BLOCKED"));
        }
        assertThat(f.records.values()).extracting(r -> r.version).containsExactly("v1", "v1");

        var forbidden = new ResponseStatusException(HttpStatus.FORBIDDEN, "denied",
                new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE));
        f.targetGuardFailures.put(2L, forbidden);
        assertThatThrownBy(() -> f.engine.evaluateUniform(uniformContext, request)).isSameAs(forbidden);
    }

    private static Stream<Arguments> confirmationOutages() {
        return Stream.of(
                Arguments.of(new BulkExecutionException(HttpStatus.SERVICE_UNAVAILABLE, "POLICY_UNAVAILABLE",
                        "private reason", "private target", Map.of("private", true), null), "POLICY_UNAVAILABLE"),
                Arguments.of(new IllegalStateException("private adapter", clientOutage()), "BULK_UNAVAILABLE"));
    }

    @ParameterizedTest
    @MethodSource("confirmationOutages")
    void confirmationAttributesTargetGuardOutageAndReplaysStoredOutcomesForBothAtomicities(
            RuntimeException outage, String expectedCode) throws Exception {
        for (var atomicity : List.of(ActionCollectionAtomicity.PER_ITEM, ActionCollectionAtomicity.ATOMIC)) {
            Fixture f = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
            f.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
            f.records.put(2L, new DomainRecord(2L, "v1", "DRAFT", 10));
            var context = ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, atomicity);
            var proposal = f.engine.evaluateUniform(context, twoTargetUpdate());
            var confirmation = new BulkConfirmationRequest(proposal.proposalId());
            f.targetGuardFailures.put(2L, outage);
            var execution = f.engine.confirm(context, confirmation, "after-policy-change");
            assertThat(execution.status()).isEqualTo(BulkExecutionStatus.COMPLETED_WITH_ERRORS);
            var items = f.engine.getExecutionResults("hr.items", UUID.fromString(execution.executionId()), 10, null);
            boolean perItem = atomicity == ActionCollectionAtomicity.PER_ITEM;
            assertThat(items.content().getFirst().status()).isEqualTo(perItem ? BulkItemStatus.CONFIRMED : BulkItemStatus.NOT_PROCESSED);
            assertThat(items.content().get(1).status()).isEqualTo(BulkItemStatus.INVALID);
            var unavailable = items.content().get(1).diagnostics().getFirst();
            assertThat(unavailable.category()).isEqualTo(ResourceCommandErrorCategory.UNAVAILABLE);
            assertThat(unavailable.code()).isEqualTo(expectedCode);
            assertThat(mapper.valueToTree(items).toString()).doesNotContain("private");
            f.targetGuardFailures.clear();
            assertThat(f.engine.confirm(context, confirmation, "after-policy-change")).isEqualTo(execution);
            assertThat(f.engine.getExecutionResults("hr.items", UUID.fromString(execution.executionId()), 10, null)).isEqualTo(items);
            assertThat(f.records.get(1L).version).isEqualTo(perItem ? "v2" : "v1");
            assertThat(f.records.get(2L).version).isEqualTo("v1");
            assertThat(f.records.get(2L).status).isEqualTo("DRAFT");
        }
    }

    @ParameterizedTest
    @MethodSource("policyOutages")
    void selectionOutageHasASanitizedProtocolErrorBeforeThereAreIndividualTargets(RuntimeException unavailable) throws Exception {
        Fixture f = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        var context = ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM);
        f.selectException = new IllegalStateException("private adapter", unavailable);
        assertThatThrownBy(() -> f.engine.evaluateUniform(context, twoTargetUpdate()))
                .isInstanceOfSatisfying(BulkExecutionException.class, ex -> {
                    assertThat(ex.status()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
                    assertThat(ex.errorCode()).isEqualTo("BULK_UNAVAILABLE");
                    assertThat(ex.getMessage()).doesNotContain("private");
                    assertThat(ex.metadata()).isEmpty();
                });
        for (HttpStatus status : List.of(HttpStatus.FORBIDDEN, HttpStatus.NOT_FOUND)) {
            var typed = new BulkExecutionException(status, "DOMAIN_SELECTION", "public reason", null, Map.of(), unavailable);
            f.selectException = typed;
            assertThatThrownBy(() -> f.engine.evaluateUniform(context, twoTargetUpdate())).isSameAs(typed);
        }
    }

    private BulkUniformEvaluationRequest<String, Map<String, Object>> twoTargetUpdate() {
        return new BulkUniformEvaluationRequest<>(BulkExecutionMode.SYNC,
                new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                        List.of(new BulkTarget<>("1", "v1"), new BulkTarget<>("2", "v1")), null, null),
                List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("ACTIVE"))));
    }

    @Test
    void twoPhaseUniformUpdateExplicitAndQueryWithDryRunRollbackAndEvents() throws Exception {
        Fixture f = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        f.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
        f.records.put(2L, new DomainRecord(2L, "v1", "DRAFT", 10));
        f.records.put(3L, new DomainRecord(3L, "v1", "LOCKED", 20)); // excluded / different status

        // Phase 1: Explicit selection DRY-RUN must rollback domain tx & discard evaluation state
        BulkUniformEvaluationRequest<String, Map<String, Object>> evalReq = new BulkUniformEvaluationRequest<>(
                BulkExecutionMode.SYNC,
                new BulkSelection<>(
                        BulkSelectionMode.EXPLICIT,
                        List.of(new BulkTarget<>("1", "v1"), new BulkTarget<>("2", "v1")),
                        null,
                        null
                ),
                List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("ACTIVE")))
        );

        BulkProposal proposal = f.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                evalReq
        );

        assertThat(proposal.status()).isEqualTo(BulkProposalStatus.READY);
        assertThat(proposal.totals().targetCount()).isEqualTo(2);
        // Strict dry-run checks: readOnly + setRollbackOnly + discardEvaluationState + no domain writes
        assertThat(f.txManager.lastReadOnly).isTrue();
        assertThat(f.txManager.lastRollbackOnly).isTrue();
        assertThat(f.discardCalls.get()).isGreaterThanOrEqualTo(2);
        assertThat(f.records.get(1L).status).isEqualTo("DRAFT");
        // PII-safe redactedIntent exposes field names only, never "ACTIVE" value
        assertThat(proposal.redactedIntent().toString()).doesNotContain("ACTIVE");
        assertThat(proposal.redactedIntent().path("fields").get(0).asText()).isEqualTo("status");

        // Pagination with String wire IDs
        var propPage1 = f.engine.getProposalResults("hr.items", UUID.fromString(proposal.proposalId()), 1, null);
        assertThat(propPage1.content()).hasSize(1);
        assertThat(propPage1.content().getFirst().id()).isEqualTo("1");
        assertThat(propPage1.next()).isNotBlank();
        var propPage2 = f.engine.getProposalResults("hr.items", UUID.fromString(proposal.proposalId()), 1, propPage1.next());
        assertThat(propPage2.content()).hasSize(1);
        assertThat(propPage2.content().getFirst().id()).isEqualTo("2");
        assertThat(propPage2.next()).isNull();

        // Fail-closed read check when actor changes
        f.actor = "other-user";
        assertThatThrownBy(() -> f.engine.getProposal("hr.items", UUID.fromString(proposal.proposalId())))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.FORBIDDEN));
        f.actor = "alice";

        // Confirm with Idempotency-Key + idempotent replay + 409 mismatch
        BulkExecution exec = f.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkConfirmationRequest(proposal.proposalId()),
                "key-1"
        );
        assertThat(exec.status()).isEqualTo(BulkExecutionStatus.COMPLETED);
        assertThat(exec.totals().confirmed()).isEqualTo(2);
        assertThat(f.records.get(1L).status).isEqualTo("ACTIVE");
        assertThat(f.records.get(1L).version).isEqualTo("v2");

        BulkExecution replay = f.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkConfirmationRequest(proposal.proposalId()),
                "key-1"
        );
        assertThat(replay.executionId()).isEqualTo(exec.executionId());

        // Consumed proposal rejected on different Idempotency-Key
        assertThatThrownBy(() -> f.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkConfirmationRequest(proposal.proposalId()),
                "key-2"
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> {
                    assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.CONFLICT);
                    assertThat(((BulkExecutionException) ex).errorCode()).isEqualTo("BULK_PROPOSAL_CONSUMED");
                });

        // QUERY selection excluding ID 1 picks IDs 2 and 3
        BulkProposal queryProposal = f.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.QUERY, null, Map.of("all", true), List.of("1")),
                        List.of(BulkFieldChange.clear("status"))
                )
        );
        assertThat(queryProposal.status()).isEqualTo(BulkProposalStatus.READY);
        assertThat(queryProposal.totals().targetCount()).isEqualTo(2);
        assertThat(f.events).anySatisfy(e -> assertThat(e).isInstanceOf(BulkProposalEvaluatedEvent.class));
        assertThat(f.events).anySatisfy(e -> assertThat(e).isInstanceOf(BulkExecutionStartedEvent.class));
        assertThat(f.events).anySatisfy(e -> assertThat(e).isInstanceOf(BulkExecutionCompletedEvent.class));
    }

    @Test
    void perItemPartialFailureAndIntegerWireIdPagination() throws Exception {
        Fixture f = new Fixture(BulkIdentityCodecs.integers(), sampleEditableFields());
        f.records.put(10, new DomainRecord(10, "v1", "DRAFT", 10));
        f.records.put(20, new DomainRecord(20, "v2", "DRAFT", 10));

        BulkItemEvaluationRequest<Integer> req = new BulkItemEvaluationRequest<>(
                BulkExecutionMode.SYNC,
                List.of(
                        new BulkItemChange<>(10, "v1", List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))),
                        new BulkItemChange<>(20, "v1", List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK"))))
                )
        );
        // Simulate ETag mismatch on item 20 during evaluation -> BLOCKED proposal with item diagnostics
        BulkProposal blocked = f.engine.evaluateItems(
                ctx("hr.items", "hr.items.bulk.update-items", BulkMode.PER_ITEM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                req
        );
        assertThat(blocked.status()).isEqualTo(BulkProposalStatus.BLOCKED);
        assertThat(blocked.totals().executable()).isEqualTo(1);
        assertThat(blocked.totals().blocked()).isEqualTo(1);
        assertThat(blocked.diagnostics()).isNotEmpty();

        var itemsPage = f.engine.getProposalResults("hr.items", UUID.fromString(blocked.proposalId()), 10, null);
        assertThat(itemsPage.content().get(0).id()).isEqualTo(10);
        assertThat(itemsPage.content().get(0).decision()).isEqualTo(BulkProposalItemResult.Decision.EXECUTABLE);
        assertThat(itemsPage.content().get(1).id()).isEqualTo(20);
        assertThat(itemsPage.content().get(1).decision()).isEqualTo(BulkProposalItemResult.Decision.BLOCKED);
        assertThat(itemsPage.content().get(1).diagnostics().getFirst().code()).isEqualTo("BULK_VERSION_CONFLICT");

        // Blocked proposal cannot be confirmed -> 409
        assertThatThrownBy(() -> f.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update-items", BulkMode.PER_ITEM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkConfirmationRequest(blocked.proposalId()),
                "blocked-key"
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.CONFLICT));

        // Ready PER_ITEM where item 20 mutates concurrently between preview & confirm -> COMPLETED_WITH_ERRORS
        BulkProposal ready = f.engine.evaluateItems(
                ctx("hr.items", "hr.items.bulk.update-items", BulkMode.PER_ITEM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkItemEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        List.of(
                                new BulkItemChange<>(10, "v1", List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))),
                                new BulkItemChange<>(20, "v2", List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK"))))
                        )
                )
        );
        f.records.get(20).version = "v3"; // concurrent modification after preview

        BulkExecution exec = f.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update-items", BulkMode.PER_ITEM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkConfirmationRequest(ready.proposalId()),
                "partial-key"
        );
        assertThat(exec.status()).isEqualTo(BulkExecutionStatus.COMPLETED_WITH_ERRORS);
        assertThat(exec.totals().confirmed()).isEqualTo(1);
        assertThat(exec.totals().conflict()).isEqualTo(1);

        var execItems = f.engine.getExecutionResults("hr.items", UUID.fromString(exec.executionId()), 10, null);
        assertThat(execItems.content().get(0).id()).isEqualTo(10);
        assertThat(execItems.content().get(0).status()).isEqualTo(BulkItemStatus.CONFIRMED);
        assertThat(execItems.content().get(1).id()).isEqualTo(20);
        assertThat(execItems.content().get(1).status()).isEqualTo(BulkItemStatus.CONFLICT);
    }

    @Test
    void atomicCommandHandlerAndAtomicRollbackZeroConfirmedInvariant() throws Exception {
        Fixture f = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        f.records.put(1L, new DomainRecord(1L, "v1", "PENDING", 10));
        f.records.put(2L, new DomainRecord(2L, "v1", "PENDING", 10));
        AtomicReference<List<Long>> atomicHandled = new AtomicReference<>();

        BulkAtomicCommandHandler<Object> handler = (context, targets) -> {
            atomicHandled.set(targets.stream().map(t -> (Long) t.domainId()).toList());
            for (var target : targets) {
                f.records.get(target.domainId()).status = "APPROVED";
                f.records.get(target.domainId()).version = "v2";
            }
            return Map.of(0, BulkItemStatus.CONFIRMED, 1, BulkItemStatus.UNCHANGED);
        };
        f.atomicHandlers.put("hr.items.approve-batch", handler);
        f.commands.put("hr.items.approve-batch", new BulkDomainCommandAdapter<>() {
            @Override
            public BulkDomainResourceAdapter.Candidate evaluate(Object id, String expectedVersion, JsonNode parameters) {
                var r = f.records.get(id);
                if (!r.version.equals(expectedVersion)) {
                    throw ResourceVersionPreconditionException.stale();
                }
                return new BulkDomainResourceAdapter.Candidate(
                        expectedVersion, mapper.createObjectNode().put("orgao", 10), parameters);
            }

            @Override
            public void execute(Object id, String expectedVersion, JsonNode evaluatedPlan) {
                throw new AssertionError("ATOMIC cross-item handler should handle execution");
            }
        });

        BulkCommandEvaluationRequest<Map<String, Object>, String, Map<String, Object>> evalReq =
                new BulkCommandEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(
                                BulkSelectionMode.EXPLICIT,
                                List.of(new BulkTarget<>("1", "v1"), new BulkTarget<>("2", "v1")),
                                null,
                                null
                        ),
                        Map.of("docId", 99)
                );

        BulkOperationContext atomicCtx = ctx(
                "hr.items", "hr.items.approve-batch", BulkMode.DOMAIN_COMMAND, ActionCollectionAtomicity.ATOMIC);
        BulkProposal proposal = f.engine.evaluateDomainCommand(atomicCtx, evalReq);
        assertThat(proposal.status()).isEqualTo(BulkProposalStatus.READY);

        BulkExecution exec = f.engine.confirm(atomicCtx, new BulkConfirmationRequest(proposal.proposalId()), "atom-1");
        assertThat(atomicHandled.get()).containsExactly(1L, 2L);
        assertThat(exec.status()).isEqualTo(BulkExecutionStatus.COMPLETED);
        assertThat(exec.totals().confirmed()).isEqualTo(1);
        assertThat(exec.totals().unchanged()).isEqualTo(1);

        // Atomic failure on item 2 must roll back item 1 AND report 0 confirmed, 1 conflict, 1 notProcessed
        Fixture rollbackFixture = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        rollbackFixture.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
        rollbackFixture.records.put(2L, new DomainRecord(2L, "v1", "DRAFT", 10));
        BulkProposal atomicUpdateProposal = rollbackFixture.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.ATOMIC),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(
                                BulkSelectionMode.EXPLICIT,
                                List.of(new BulkTarget<>("1", "v1"), new BulkTarget<>("2", "v1")),
                                null,
                                null
                        ),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))
                )
        );
        rollbackFixture.failRuleOnId.set(2L);

        BulkExecution rolledBack = rollbackFixture.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.ATOMIC),
                new BulkConfirmationRequest(atomicUpdateProposal.proposalId()),
                "atom-fail-1"
        );
        assertThat(rolledBack.status()).isEqualTo(BulkExecutionStatus.COMPLETED_WITH_ERRORS);
        assertThat(rolledBack.totals().confirmed()).isZero();
        assertThat(rolledBack.totals().invalid()).isEqualTo(1);
        assertThat(rolledBack.totals().notProcessed()).isEqualTo(1);
        assertThat(rollbackFixture.txManager.lastRollbackOnly).isTrue();
    }

    @Test
    void expiredProposalConcurrencyLimitWithoutBurningProposalFactsGuardAndLeaseReconcile() throws Exception {
        Fixture f = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        f.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 99));
        f.properties.setProposalTtl(Duration.ofMillis(10));
        f.properties.setMaxConcurrentPerTenant(1);

        BulkOperationContext context = ctx(
                "hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM);
        BulkProposal shortLived = f.engine.evaluateUniform(
                context,
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("1", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("X")))
                )
        );
        Thread.sleep(25);
        assertThatThrownBy(() -> f.engine.confirm(context, new BulkConfirmationRequest(shortLived.proposalId()), "exp-1"))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.GONE));

        // Concurrency limit 429 must NOT mark proposal consumed; idempotent replay STILL succeeds at limit!
        f.properties.setProposalTtl(Duration.ofMinutes(10));
        BulkProposal ready = f.engine.evaluateUniform(
                context,
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("1", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("Y")))
                )
        );
        // Seed 1 active execution for tenant "default" with an expired lease
        f.seedActiveExecutionWithLease("other-op", "replay-at-limit", ready.proposalId(), Instant.now().minusSeconds(60));
        // 1) Distinct proposal hits 429 AND keeps its proposal unconsumed
        BulkProposal queuedProposal = f.engine.evaluateUniform(
                context,
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("1", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("Z")))
                )
        );
        assertThatThrownBy(() -> f.engine.confirm(context, new BulkConfirmationRequest(queuedProposal.proposalId()), "k-429"))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS));
        assertThat(f.store.findProposal("default", "hr.items", UUID.fromString(queuedProposal.proposalId()))
                .orElseThrow().consumedAt()).isNull();

        // 2) Reconcile expired lease frees the tenant slot and marks stale RUNNING -> RECONCILIATION_REQUIRED
        int reconciled = f.maintenanceService.reconcileExpiredLeases();
        assertThat(reconciled).isEqualTo(1);

        // Now queuedProposal can be confirmed cleanly!
        BulkExecution confirmedAfterSlotFree = f.engine.confirm(
                context, new BulkConfirmationRequest(queuedProposal.proposalId()), "k-429");
        assertThat(confirmedAfterSlotFree.status()).isEqualTo(BulkExecutionStatus.COMPLETED);

        // Facts-based read reauthorization hook rejects restricted organization (orgao 99)
        f.allowedReadOrg = 10;
        assertThatThrownBy(() -> f.engine.getExecutionResults(
                "hr.items", UUID.fromString(confirmedAfterSlotFree.executionId()), 10, null))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.FORBIDDEN));
    }

    @Test
    void crossActorConfirmHijackAndReplayAreDeniedWithoutConsumingProposal() throws Exception {
        Fixture f = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        f.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));

        BulkProposal proposal = f.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("1", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("APPROVED")))
                )
        );

        // Bob tries to confirm Alice's proposal -> 403 without burning proposal!
        f.actor = "bob";
        assertThatThrownBy(() -> f.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM, "bob"),
                new BulkConfirmationRequest(proposal.proposalId()),
                "bob-hijack-key"
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.FORBIDDEN));
        assertThat(f.store.findProposal("default", "hr.items", UUID.fromString(proposal.proposalId()))
                .orElseThrow().consumedAt()).isNull();

        // Alice can still confirm her proposal afterwards.
        f.actor = "alice";
        BulkExecution exec = f.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkConfirmationRequest(proposal.proposalId()),
                "alice-key-1"
        );
        assertThat(exec.status()).isEqualTo(BulkExecutionStatus.COMPLETED);

        // Bob cannot replay Alice's Idempotency-Key + proposalId to leak the execution receipt -> 403!
        f.actor = "bob";
        assertThatThrownBy(() -> f.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM, "bob"),
                new BulkConfirmationRequest(proposal.proposalId()),
                "alice-key-1"
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.FORBIDDEN));
    }

    @Test
    void commitTimeExceptionsInPerItemAndAtomicAreTranslatedWithoutLeavingRunningState() throws Exception {
        // 1. PER_ITEM commit-time DataIntegrityViolationException wrapped in TransactionSystemException
        Fixture perItem = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        perItem.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
        perItem.records.put(2L, new DomainRecord(2L, "v1", "DRAFT", 10));
        BulkProposal perItemProp = perItem.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                List.of(new BulkTarget<>("1", "v1"), new BulkTarget<>("2", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))
                )
        );
        perItem.txManager.throwOnCommit = new TransactionSystemException(
                "Could not commit JPA transaction",
                new DataIntegrityViolationException("uq_item_code"));

        BulkExecution perItemExec = perItem.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkConfirmationRequest(perItemProp.proposalId()),
                "commit-per-item"
        );
        assertThat(perItemExec.status()).isEqualTo(BulkExecutionStatus.COMPLETED_WITH_ERRORS);
        assertThat(perItemExec.totals().conflict()).isEqualTo(1);
        assertThat(perItemExec.totals().confirmed()).isEqualTo(1);
        assertThat(perItem.store.countActiveExecutions("default")).isZero();

        var itemPage = perItem.engine.getExecutionResults(
                "hr.items", UUID.fromString(perItemExec.executionId()), 10, null);
        assertThat(itemPage.content().get(0).status()).isEqualTo(BulkItemStatus.CONFLICT);
        assertThat(itemPage.content().get(0).diagnostics().getFirst().code()).isEqualTo("BULK_DATA_INTEGRITY_CONFLICT");
        assertThat(itemPage.content().get(1).status()).isEqualTo(BulkItemStatus.CONFIRMED);

        // 2. ATOMIC uses PROPAGATION_REQUIRES_NEW and translates commit-time OptimisticLockingFailureException
        Fixture atomic = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        atomic.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
        atomic.records.put(2L, new DomainRecord(2L, "v1", "DRAFT", 10));
        BulkProposal atomicProp = atomic.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.ATOMIC),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                List.of(new BulkTarget<>("1", "v1"), new BulkTarget<>("2", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))
                )
        );
        atomic.txManager.propagations.clear();
        atomic.txManager.throwOnCommit = new OptimisticLockingFailureException("stale version at flush");

        BulkExecution atomicExec = atomic.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.ATOMIC),
                new BulkConfirmationRequest(atomicProp.proposalId()),
                "commit-atomic"
        );
        assertThat(atomic.txManager.propagations).containsExactly(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        assertThat(atomicExec.status()).isEqualTo(BulkExecutionStatus.COMPLETED_WITH_ERRORS);
        assertThat(atomicExec.totals().confirmed()).isZero();
        assertThat(atomicExec.totals().notProcessed()).isEqualTo(2);
        assertThat(atomicExec.diagnostics()).extracting(d -> d.code()).containsExactly("BULK_VERSION_CONFLICT");
        assertThat(atomic.store.countActiveExecutions("default")).isZero();
    }

    @Test
    void executorCrashTransitionsToReconciliationRequiredAndPreFlushSameVersionReportsConfirmed() throws Exception {
        // 1. Pre-flush unchanged version inside tx (e.g., Hibernate @Version increment deferred to flush) -> CONFIRMED
        Fixture preFlush = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        preFlush.mutateVersionOnWrite = false;
        preFlush.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));

        BulkProposal p1 = preFlush.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("1", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))
                )
        );
        BulkExecution confirmedExec = preFlush.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkConfirmationRequest(p1.proposalId()),
                "pre-flush"
        );
        assertThat(confirmedExec.status()).isEqualTo(BulkExecutionStatus.COMPLETED);
        assertThat(confirmedExec.totals().confirmed()).isEqualTo(1);
        assertThat(confirmedExec.totals().unchanged()).isZero();

        // 2. Unexpected crash escaping BulkExecutor frees active quota slot and marks RECONCILIATION_REQUIRED
        InMemoryBulkStore crashStore = new InMemoryBulkStore();
        PraxisBulkProperties props = new PraxisBulkProperties();
        RecordingTxManager tx = new RecordingTxManager();
        BulkExecutor explodingExecutor = new BulkExecutor() {
            @Override public boolean supports(BulkExecutionMode mode) { return mode == BulkExecutionMode.SYNC; }
            @Override public <ID, F> BulkExecution execute(
                    BulkOperationContext context,
                    BulkResourceBinding<ID, F> binding,
                    org.praxisplatform.bulk.model.StoredBulkProposal proposal,
                    StoredBulkExecution reservedExecution
            ) {
                throw new IllegalStateException("Simulated OOM/infrastructure boom");
            }
        };
        Fixture base = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        BulkEditableFields crashEditable = sampleEditableFields();
        DefaultBulkOperationEngine crashEngine = new DefaultBulkOperationEngine(
                crashStore,
                crashStore,
                key -> Optional.of(new BulkResourceBinding<>(
                        "hr.items",
                        base.recordsAdapter(),
                        (BulkIdentityCodec) BulkIdentityCodecs.longs(),
                        crashEditable,
                        Map.of(),
                        Map.of()
                )),
                new BulkTenantScopeResolver() {
                    @Override public String currentTenantScope() { return "default"; }
                    @Override public String currentActor() { return "alice"; }
                },
                new BulkAuthorizationGuard() {},
                new DefaultBulkIntentRedactor(mapper),
                new DefaultBulkDiagnosticTranslator(),
                List.of(explodingExecutor),
                tx,
                props,
                mapper,
                null,
                BulkMetricsRecorder.NOOP
        );
        base.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
        BulkProposal crashProp = crashEngine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("1", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))
                )
        );
        assertThatThrownBy(() -> crashEngine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkConfirmationRequest(crashProp.proposalId()),
                "crash-key"
        )).isInstanceOf(IllegalStateException.class);

        assertThat(crashStore.countActiveExecutions("default")).isZero();
    }

    @Test
    void queryModeValidationNoSilentTruncationPerTargetVersionErrorAndMismatchedWireId() throws Exception {
        Fixture f = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        f.properties.setDefaultMaxTargets(2);
        f.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
        f.records.put(2L, new DomainRecord(2L, "v1", "DRAFT", 10));
        f.records.put(3L, new DomainRecord(3L, "v1", "DRAFT", 10));
        f.commands.put("hr.items.approve", new BulkDomainCommandAdapter<>() {
            @Override public BulkDomainResourceAdapter.Candidate evaluate(Object id, String expectedVersion, JsonNode parameters) {
                return new BulkDomainResourceAdapter.Candidate(expectedVersion, null, parameters);
            }
            @Override public void execute(Object id, String expectedVersion, JsonNode evaluatedPlan) {}
        });

        // 1. QUERY rejected on ATOMIC and DOMAIN_COMMAND -> 422 BULK_SELECTION_MODE_UNSUPPORTED
        assertThatThrownBy(() -> f.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.ATOMIC),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.QUERY, null, Map.of("all", true), List.of()),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))
                )
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> {
                    assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
                    assertThat(((BulkExecutionException) ex).errorCode()).isEqualTo("BULK_SELECTION_MODE_UNSUPPORTED");
                });

        assertThatThrownBy(() -> f.engine.evaluateDomainCommand(
                ctx("hr.items", "hr.items.approve", BulkMode.DOMAIN_COMMAND, ActionCollectionAtomicity.PER_ITEM),
                new BulkCommandEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.QUERY, null, Map.of("all", true), List.of()),
                        Map.of("reason", "test")
                )
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> {
                    assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
                    assertThat(((BulkExecutionException) ex).errorCode()).isEqualTo("BULK_SELECTION_MODE_UNSUPPORTED");
                });

        // 2. QUERY returning maxTargets + 1 (3 records when max is 2) rejects without silent truncation
        assertThatThrownBy(() -> f.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.QUERY, null, Map.of("all", true), List.of()),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))
                )
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> {
                    assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
                    assertThat(((BulkExecutionException) ex).errorCode()).isEqualTo("BULK_TARGET_LIMIT_EXCEEDED");
                });

        // 3. Per-target currentVersion failure inside QUERY marks only that target BLOCKED
        f.failVersionOnId = 2L;
        BulkProposal partialQuery = f.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.QUERY, null, Map.of("all", true), List.of("1")),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))
                )
        );
        f.failVersionOnId = null;
        assertThat(partialQuery.status()).isEqualTo(BulkProposalStatus.BLOCKED);
        assertThat(partialQuery.totals().executable()).isEqualTo(1);
        assertThat(partialQuery.totals().blocked()).isEqualTo(1);

        // 4. Mismatched wire ID type: Integer on longs() -> 422 BULK_TARGET_INVALID
        assertThatThrownBy(() -> f.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                List.of(new BulkTarget<>(1, "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))
                )
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> {
                    assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
                    assertThat(((BulkExecutionException) ex).errorCode()).isEqualTo("BULK_TARGET_INVALID");
                });

        // 5. Mismatched wire ID type: String on integers() -> 422 BULK_TARGET_INVALID
        Fixture intFixture = new Fixture(BulkIdentityCodecs.integers(), sampleEditableFields());
        intFixture.records.put(1, new DomainRecord(1, "v1", "DRAFT", 10));
        assertThatThrownBy(() -> intFixture.engine.evaluateItems(
                ctx("hr.items", "hr.items.bulk.update-items", BulkMode.PER_ITEM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkItemEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        List.of(new BulkItemChange<>("1", "v1",
                                List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))))
                )
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> {
                    assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
                    assertThat(((BulkExecutionException) ex).errorCode()).isEqualTo("BULK_TARGET_INVALID");
                });
    }

    @Test
    void operationKillSwitchAndActorScopedIdempotencyAndQueryPrivacyAndDiagnostics() throws Exception {
        Fixture f = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        f.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
        f.records.put(2L, new DomainRecord(2L, "v1", "DRAFT", 10));

        // 1. Per-operation kill-switch blocks both evaluate and confirm (503)
        BulkProposal activeProp = f.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("1", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))
                )
        );
        var disableOp = new PraxisBulkProperties.OperationOverride();
        disableOp.setEnabled(false);
        f.properties.getOperations().put("hr.items.bulk.update", disableOp);

        assertThatThrownBy(() -> f.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("1", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))
                )
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE));

        assertThatThrownBy(() -> f.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkConfirmationRequest(activeProp.proposalId()),
                "killed-confirm"
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE));

        f.properties.getOperations().clear();

        // 2. Two actors in same tenant can use same Idempotency-Key independently (and no cross-actor oracle)
        BulkExecution aliceExec = f.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM, "alice"),
                new BulkConfirmationRequest(activeProp.proposalId()),
                "shared-idem-key"
        );
        assertThat(aliceExec.status()).isEqualTo(BulkExecutionStatus.COMPLETED);

        f.actor = "bob";
        assertThatThrownBy(() -> f.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM, "bob"),
                new BulkConfirmationRequest(UUID.randomUUID().toString()),
                "shared-idem-key"
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.NOT_FOUND));

        BulkProposal bobProp = f.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM, "bob"),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("2", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))
                )
        );
        BulkExecution bobExec = f.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM, "bob"),
                new BulkConfirmationRequest(bobProp.proposalId()),
                "shared-idem-key"
        );
        assertThat(bobExec.status()).isEqualTo(BulkExecutionStatus.COMPLETED);
        assertThat(bobExec.executionId()).isNotEqualTo(aliceExec.executionId());
        f.actor = "alice";

        // 3. QUERY skips currentVersion() on unauthorized targets and maps invalid readFilter -> 422 BULK_FILTER_INVALID
        f.deniedTargetIds.add(2L);
        f.currentVersionCalls.clear();
        BulkProposal queryFiltered = f.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.QUERY, null, Map.of("q", "x"), List.of()),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))
                )
        );
        assertThat(queryFiltered.status()).isEqualTo(BulkProposalStatus.BLOCKED);
        assertThat(f.currentVersionCalls).containsExactly(1L);
        var queryItems = f.engine.getProposalResults(
                "hr.items", UUID.fromString(queryFiltered.proposalId()), 10, null);
        assertThat(queryItems.content().get(1).diagnostics().getFirst().code()).isEqualTo("BULK_TARGET_UNAVAILABLE");
        f.deniedTargetIds.clear();

        f.throwOnReadFilter = true;
        assertThatThrownBy(() -> f.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.QUERY, null, mapper.createObjectNode().put("bad", 1), List.of()),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))
                )
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> {
                    assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
                    assertThat(((BulkExecutionException) ex).errorCode()).isEqualTo("BULK_FILTER_INVALID");
                });
        f.throwOnReadFilter = false;

        // 4. Oversized Idempotency-Key (>255) -> 400 and oversized wire ID (>255) -> 422
        assertThatThrownBy(() -> f.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkConfirmationRequest(activeProp.proposalId()),
                "k".repeat(256)
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> {
                    assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.BAD_REQUEST);
                    assertThat(((BulkExecutionException) ex).errorCode()).isEqualTo("BULK_IDEMPOTENCY_KEY_INVALID");
                });

        Fixture strFixture = new Fixture(BulkIdentityCodecs.strings(), sampleEditableFields());
        assertThatThrownBy(() -> strFixture.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                List.of(new BulkTarget<>("x".repeat(256), "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))
                )
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> {
                    assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
                    assertThat(((BulkExecutionException) ex).errorCode()).isEqualTo("BULK_TARGET_INVALID");
                });

        // 5. PessimisticLockingFailureException -> BULK_LOCK_CONFLICT and wrapped internal IAE -> UNEXPECTED_SANITIZED
        DefaultBulkDiagnosticTranslator translator = new DefaultBulkDiagnosticTranslator();
        var lockTranslated = translator.translate(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new CannotAcquireLockException("deadlock detected"));
        assertThat(lockTranslated.itemStatus()).isEqualTo(BulkItemStatus.CONFLICT);
        assertThat(lockTranslated.message().code()).isEqualTo("BULK_LOCK_CONFLICT");

        var internalTranslated = translator.translate(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new RuntimeException("outer", new IllegalArgumentException("secret internal schema details")));
        assertThat(internalTranslated.itemStatus()).isEqualTo(BulkItemStatus.INVALID);
        assertThat(internalTranslated.message().category())
                .isEqualTo(org.praxisplatform.uischema.command.ResourceCommandErrorCategory.UNEXPECTED_SANITIZED);
        assertThat(internalTranslated.message().message()).doesNotContain("secret internal schema details");
    }

    @Test
    void partialTotalsOnCrashLeaseRenewalAndAtomicHandlerExactOrdinalAttribution() throws Exception {
        // 1. ATOMIC handler failing at ordinal 1 blames ordinal 1 (not 0)
        Fixture atomicFixture = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        atomicFixture.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
        atomicFixture.records.put(2L, new DomainRecord(2L, "v1", "DRAFT", 10));
        atomicFixture.commands.put("hr.items.check-batch", new BulkDomainCommandAdapter<>() {
            @Override public BulkDomainResourceAdapter.Candidate evaluate(Object id, String ver, JsonNode params) {
                return new BulkDomainResourceAdapter.Candidate(ver, null, params);
            }
            @Override public void execute(Object id, String ver, JsonNode plan) {}
        });
        atomicFixture.atomicHandlers.put("hr.items.check-batch",
                (c, targets) -> Map.of(0, BulkItemStatus.CONFIRMED, 1, BulkItemStatus.INVALID));

        BulkOperationContext atomicCtx = ctx(
                "hr.items", "hr.items.check-batch", BulkMode.DOMAIN_COMMAND, ActionCollectionAtomicity.ATOMIC);
        BulkProposal atomicProp = atomicFixture.engine.evaluateDomainCommand(
                atomicCtx,
                new BulkCommandEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                List.of(new BulkTarget<>("1", "v1"), new BulkTarget<>("2", "v1")), null, null),
                        Map.of("ok", true)
                )
        );
        BulkExecution atomicExec = atomicFixture.engine.confirm(
                atomicCtx, new BulkConfirmationRequest(atomicProp.proposalId()), "atomic-ord1");
        assertThat(atomicExec.status()).isEqualTo(BulkExecutionStatus.COMPLETED_WITH_ERRORS);
        assertThat(atomicExec.totals().notProcessed()).isEqualTo(1);
        assertThat(atomicExec.totals().invalid()).isEqualTo(1);
        var atomicItems = atomicFixture.engine.getExecutionResults(
                "hr.items", UUID.fromString(atomicExec.executionId()), 10, null);
        assertThat(atomicItems.content().get(0).status()).isEqualTo(BulkItemStatus.NOT_PROCESSED);
        assertThat(atomicItems.content().get(0).diagnostics().getFirst().code()).isEqualTo("BULK_ATOMIC_ROLLED_BACK");
        assertThat(atomicItems.content().get(1).status()).isEqualTo(BulkItemStatus.INVALID);
        assertThat(atomicItems.content().get(1).diagnostics().getFirst().code()).isEqualTo("BULK_ATOMIC_ITEM_FAILED");

        // 2. PER_ITEM mid-loop crash persists accurate partial totals (confirmed=1, pending=1)
        InMemoryBulkStore baseCrashStore = new InMemoryBulkStore();
        AtomicInteger itemWrites = new AtomicInteger();
        var failingOnSecondItemStore = new org.praxisplatform.bulk.spi.BulkExecutionStore() {
            @Override public ConfirmReservation reserveConfirmation(
                    String t, String r, String o, UUID p, String k, String a, String c,
                    String ow, Instant l, int mpt, int mg, Instant n) {
                return baseCrashStore.reserveConfirmation(t, r, o, p, k, a, c, ow, l, mpt, mg, n);
            }
            @Override public long countActiveExecutions(String tenantScope) {
                return baseCrashStore.countActiveExecutions(tenantScope);
            }
            @Override public void recordItemResult(UUID executionId, org.praxisplatform.bulk.model.StoredBulkExecutionItem item) {
                if (itemWrites.incrementAndGet() == 2) {
                    throw new IllegalStateException("Simulated store boom on item 1");
                }
                baseCrashStore.recordItemResult(executionId, item);
            }
            @Override public void appendItemResults(UUID id, List<org.praxisplatform.bulk.model.StoredBulkExecutionItem> items) {
                baseCrashStore.appendItemResults(id, items);
            }
            @Override public boolean updateExecution(
                    UUID id, BulkExecutionStatus s, BulkExecutionTotals tot,
                    List<org.praxisplatform.uischema.command.ResourceCommandMessage> d,
                    Long bj, Instant le, Instant up, Instant term) {
                return baseCrashStore.updateExecution(id, s, tot, d, bj, le, up, term);
            }
            @Override public boolean syncReconciliationTotals(UUID id, BulkExecutionTotals tot, Instant up) {
                return baseCrashStore.syncReconciliationTotals(id, tot, up);
            }
            @Override public Optional<StoredBulkExecution> findExecution(String t, String r, UUID id) {
                return baseCrashStore.findExecution(t, r, id);
            }
            @Override public boolean isCancelRequested(UUID id) {
                return baseCrashStore.isCancelRequested(id);
            }
            @Override public org.praxisplatform.uischema.dto.CursorPage<org.praxisplatform.bulk.model.StoredBulkExecutionItem>
                    findExecutionItems(String t, String r, UUID id, int sz, Integer a) {
                return baseCrashStore.findExecutionItems(t, r, id, sz, a);
            }
            @Override public boolean markCancelRequested(String t, String r, UUID id, Instant n) {
                return baseCrashStore.markCancelRequested(t, r, id, n);
            }
            @Override public int reconcileExpiredLeases(Instant lc, Instant n, int l) {
                return baseCrashStore.reconcileExpiredLeases(lc, n, l);
            }
            @Override public int purgeTerminated(Instant tc, int l) {
                return baseCrashStore.purgeTerminated(tc, l);
            }
        };

        PraxisBulkProperties crashProps = new PraxisBulkProperties();
        RecordingTxManager crashTx = new RecordingTxManager();
        BulkDiagnosticTranslator crashTranslator = new DefaultBulkDiagnosticTranslator();
        Fixture donor = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        donor.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
        donor.records.put(2L, new DomainRecord(2L, "v1", "DRAFT", 10));
        SpringSyncBulkExecutor crashExec = new SpringSyncBulkExecutor(
                crashTx, baseCrashStore, failingOnSecondItemStore, new BulkAuthorizationGuard() {}, crashTranslator, crashProps);
        BulkEditableFields editable = sampleEditableFields();
        DefaultBulkOperationEngine crashEngine = new DefaultBulkOperationEngine(
                baseCrashStore,
                failingOnSecondItemStore,
                key -> Optional.of(new BulkResourceBinding<>(
                        "hr.items", donor.recordsAdapter(), (BulkIdentityCodec) BulkIdentityCodecs.longs(), editable, Map.of(), Map.of())),
                new BulkTenantScopeResolver() {
                    @Override public String currentTenantScope() { return "default"; }
                    @Override public String currentActor() { return "alice"; }
                },
                new BulkAuthorizationGuard() {},
                new DefaultBulkIntentRedactor(mapper),
                crashTranslator,
                List.of(crashExec),
                crashTx,
                crashProps,
                mapper,
                null,
                BulkMetricsRecorder.NOOP
        );
        BulkProposal crashProp = crashEngine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                List.of(new BulkTarget<>("1", "v1"), new BulkTarget<>("2", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))
                )
        );
        assertThatThrownBy(() -> crashEngine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkConfirmationRequest(crashProp.proposalId()),
                "crash-mid"
        )).isInstanceOf(IllegalStateException.class);

        UUID crashedExecId = ((org.praxisplatform.bulk.spi.BulkExecutionStore.ConfirmReservation.IdempotentReplay)
                baseCrashStore.reserveConfirmation(
                        "default", "hr.items", "hr.items.bulk.update",
                        UUID.fromString(crashProp.proposalId()), "crash-mid",
                        "alice", null, "pod", Instant.now().plusSeconds(60), 10, 50, Instant.now()))
                .existingExecution().executionId();
        StoredBulkExecution partialRecon = baseCrashStore.findExecution("default", "hr.items", crashedExecId).orElseThrow();
        assertThat(partialRecon.status()).isEqualTo(BulkExecutionStatus.RECONCILIATION_REQUIRED);
        assertThat(partialRecon.totals().confirmed()).isEqualTo(1);
        assertThat(partialRecon.totals().unknown()).isEqualTo(1);
        assertThat(partialRecon.totals().pending()).isZero();

        // 3. Lease renewal runs on slow PER_ITEM and stops before mutating item 2 when lease is lost externally
        Fixture leaseFixture = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        leaseFixture.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
        leaseFixture.records.put(2L, new DomainRecord(2L, "v1", "DRAFT", 10));
        leaseFixture.properties.setExecutionLeaseDuration(Duration.ofSeconds(1));
        leaseFixture.onUpdateCallback = id -> {
            if (Long.valueOf(1L).equals(id)) {
                try {
                    Thread.sleep(1_050L);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
                leaseFixture.store.reconcileExpiredLeases(
                        Instant.now().plusSeconds(300), Instant.now().plusSeconds(300), 10);
            }
        };
        BulkProposal leaseProp = leaseFixture.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                List.of(new BulkTarget<>("1", "v1"), new BulkTarget<>("2", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))
                )
        );
        BulkExecution lostLeaseExec = leaseFixture.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkConfirmationRequest(leaseProp.proposalId()),
                "lease-lost"
        );
        assertThat(lostLeaseExec.status()).isEqualTo(BulkExecutionStatus.RECONCILIATION_REQUIRED);
        assertThat(lostLeaseExec.totals().confirmed()).isEqualTo(1);
        assertThat(lostLeaseExec.totals().pending()).isEqualTo(1);
        assertThat(leaseFixture.records.get(1L).status).isEqualTo("DONE");
        assertThat(leaseFixture.records.get(2L).status).isEqualTo("DRAFT");
    }

    @Test
    void round3SecurityContractsAtomicLeaseErrorPropagationAndBatchCancel() throws Exception {
        // 1. Authorization BEFORE cursor decode / item store reads (no cursor oracle)
        Fixture f = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        f.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
        f.records.put(2L, new DomainRecord(2L, "v1", "DRAFT", 10));
        AtomicInteger itemQueryCalls = new AtomicInteger();
        var spyingStore = new org.praxisplatform.bulk.spi.BulkProposalStore() {
            @Override public void saveProposal(
                    org.praxisplatform.bulk.model.StoredBulkProposal p,
                    List<org.praxisplatform.bulk.model.StoredBulkProposalItem> i) { f.store.saveProposal(p, i); }
            @Override public Optional<org.praxisplatform.bulk.model.StoredBulkProposal> findProposal(
                    String t, String r, UUID id) { return f.store.findProposal(t, r, id); }
            @Override public org.praxisplatform.uischema.dto.CursorPage<org.praxisplatform.bulk.model.StoredBulkProposalItem>
                    findProposalItems(String t, String r, UUID id, int sz, Integer a) {
                itemQueryCalls.incrementAndGet();
                return f.store.findProposalItems(t, r, id, sz, a);
            }
            @Override public List<org.praxisplatform.bulk.model.StoredBulkProposalItem> findProposalItemsByDecision(
                    UUID id, BulkProposalItemResult.Decision d, Integer a, int l) {
                return f.store.findProposalItemsByDecision(id, d, a, l);
            }
            @Override public int purgeExpiredProposals(Instant u, Instant c, int l) {
                return f.store.purgeExpiredProposals(u, c, l);
            }
        };
        BulkEditableFields spyEditable = sampleEditableFields();
        SpringSyncBulkExecutor spyExecutor = new SpringSyncBulkExecutor(
                f.txManager, spyingStore, f.store, new BulkAuthorizationGuard() {}, new DefaultBulkDiagnosticTranslator(), f.properties);
        DefaultBulkOperationEngine spyEngine = new DefaultBulkOperationEngine(
                spyingStore, f.store,
                key -> Optional.of(new BulkResourceBinding<>(
                        "hr.items", f.recordsAdapter(), (BulkIdentityCodec) BulkIdentityCodecs.longs(), spyEditable, Map.of(), Map.of())),
                new BulkTenantScopeResolver() {
                    @Override public String currentTenantScope() { return "default"; }
                    @Override public String currentActor() { return f.actor; }
                },
                new BulkAuthorizationGuard() {},
                new DefaultBulkIntentRedactor(mapper),
                new DefaultBulkDiagnosticTranslator(),
                List.of(spyExecutor),
                f.txManager, f.properties, mapper, null, BulkMetricsRecorder.NOOP);

        BulkProposal authProp = spyEngine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("1", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))
                )
        );
        f.actor = "attacker";
        assertThatThrownBy(() -> spyEngine.getProposalResults(
                "hr.items", UUID.fromString(authProp.proposalId()), 10, "not-valid-base64!!!"))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.FORBIDDEN));
        assertThat(itemQueryCalls.get()).isZero();
        f.actor = "alice";

        // 2. Confirm rejects atomicity mismatch cleanly without burning proposal
        assertThatThrownBy(() -> spyEngine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.ATOMIC),
                new BulkConfirmationRequest(authProp.proposalId()),
                "mismatch-key"
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> {
                    assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.CONFLICT);
                    assertThat(((BulkExecutionException) ex).errorCode()).isEqualTo("BULK_PROPOSAL_CONTRACT_MISMATCH");
                });
        assertThat(f.store.findProposal("default", "hr.items", UUID.fromString(authProp.proposalId()))
                .orElseThrow().consumedAt()).isNull();

        // 3. java.lang.Error propagates out of PER_ITEM and ATOMIC instead of being swallowed as INVALID
        Fixture errPerItem = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        errPerItem.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
        errPerItem.records.put(2L, new DomainRecord(2L, "v1", "DRAFT", 10));
        BulkProposal errPerItemProp = errPerItem.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                List.of(new BulkTarget<>("1", "v1"), new BulkTarget<>("2", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))
                )
        );
        errPerItem.onUpdateCallback = id -> {
            if (Long.valueOf(2L).equals(id)) {
                throw new AssertionError("Simulated JVM fatal error");
            }
        };
        assertThatThrownBy(() -> errPerItem.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkConfirmationRequest(errPerItemProp.proposalId()),
                "err-per-item"
        )).isInstanceOf(AssertionError.class);

        UUID errPerItemExecId = ((org.praxisplatform.bulk.spi.BulkExecutionStore.ConfirmReservation.IdempotentReplay)
                errPerItem.store.reserveConfirmation(
                        "default", "hr.items", "hr.items.bulk.update",
                        UUID.fromString(errPerItemProp.proposalId()), "err-per-item",
                        "alice", null, "pod", Instant.now().plusSeconds(60), 10, 50, Instant.now()))
                .existingExecution().executionId();
        StoredBulkExecution reconErrPerItem = errPerItem.store.findExecution("default", "hr.items", errPerItemExecId).orElseThrow();
        assertThat(reconErrPerItem.status()).isEqualTo(BulkExecutionStatus.RECONCILIATION_REQUIRED);
        assertThat(reconErrPerItem.totals().confirmed()).isEqualTo(1);
        assertThat(reconErrPerItem.totals().pending()).isEqualTo(1);

        Fixture errAtomic = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        errAtomic.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
        BulkProposal errAtomicProp = errAtomic.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.ATOMIC),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("1", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))
                )
        );
        errAtomic.onUpdateCallback = id -> {
            throw new AssertionError("Simulated JVM fatal error in ATOMIC");
        };
        assertThatThrownBy(() -> errAtomic.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.ATOMIC),
                new BulkConfirmationRequest(errAtomicProp.proposalId()),
                "err-atomic"
        )).isInstanceOf(AssertionError.class);
        assertThat(errAtomic.txManager.lastRollbackOnly).isTrue();
        assertThat(errAtomic.store.countActiveExecutions("default")).isZero();

        // 4. ATOMIC pre-commit lease loss rolls back host tx cleanly without writing execution items
        Fixture atomicLeaseFixture = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        atomicLeaseFixture.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
        atomicLeaseFixture.properties.setExecutionLeaseDuration(Duration.ofSeconds(1));
        BulkProposal atomicLeaseProp = atomicLeaseFixture.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.ATOMIC),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("1", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))
                )
        );
        atomicLeaseFixture.onUpdateCallback = id -> atomicLeaseFixture.store.reconcileExpiredLeases(
                Instant.now().plusSeconds(300), Instant.now().plusSeconds(300), 10);
        BulkExecution atomicLeaseExec = atomicLeaseFixture.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.ATOMIC),
                new BulkConfirmationRequest(atomicLeaseProp.proposalId()),
                "atomic-lease-loss"
        );
        assertThat(atomicLeaseExec.status()).isEqualTo(BulkExecutionStatus.RECONCILIATION_REQUIRED);
        assertThat(atomicLeaseFixture.txManager.lastRollbackOnly).isTrue();
        assertThat(atomicLeaseFixture.engine.getExecutionResults(
                "hr.items", UUID.fromString(atomicLeaseExec.executionId()), 10, null).content()).isEmpty();

        // 5. Validation & diagnostics hardening (expectedVersion > 255, AccessDenied/Rule on select, sanitized messages, BulkLimitsResolver)
        assertThatThrownBy(() -> f.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                List.of(new BulkTarget<>("1", "v".repeat(256))), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))
                )
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).errorCode()).isEqualTo("BULK_VERSION_INVALID"));

        f.selectException = new AccessDeniedException("SECRET_SPRING_EL_ROLE");
        assertThatThrownBy(() -> f.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("1", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))
                )
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.FORBIDDEN));

        f.selectException = new PraxisRuleViolationException(new SlotViolationDetail(
                "RULE_SEL", "slot", "bind", null, DecisionStage.DOMAIN_DECISION,
                RuleDecision.DENY, "status", "Selecao bloqueada por regra.", null));
        assertThatThrownBy(() -> f.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("1", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))
                )
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).errorCode()).isEqualTo("RULE_SEL"));
        f.selectException = null;

        DefaultBulkDiagnosticTranslator translator = new DefaultBulkDiagnosticTranslator();
        BulkOperationContext uCtx = ctx(
                "hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM);
        var secDiag = translator.translate(uCtx, new AccessDeniedException("hasRole('SECRET_INTERNAL')"));
        assertThat(secDiag.message().message()).doesNotContain("SECRET_INTERNAL");
        var iaeDiag = translator.translate(uCtx, new IllegalArgumentException("com.secret.Entity.secretField invalid"));
        assertThat(iaeDiag.message().message()).doesNotContain("com.secret");
        var multiRuleDiag = translator.translate(uCtx, new PraxisRuleViolationException(List.of(
                new SlotViolationDetail("R1", "s1", "b1", null, DecisionStage.DOMAIN_DECISION,
                        RuleDecision.DENY, "a", "Primeira regra falhou.", null),
                new SlotViolationDetail("R2", "s2", "b2", null, DecisionStage.DOMAIN_DECISION,
                        RuleDecision.DENY, "b", "Segunda regra falhou.", null))));
        assertThat(multiRuleDiag.itemStatus()).isEqualTo(BulkItemStatus.INVALID);
        assertThat(multiRuleDiag.message().category()).isEqualTo(ResourceCommandErrorCategory.VALIDATION);
        assertThat(multiRuleDiag.message().code()).isEqualTo("R1");
        assertThat(multiRuleDiag.message().message())
                .contains("Primeira regra falhou.")
                .contains("Segunda regra falhou.");

        PraxisBulkProperties limitProps = new PraxisBulkProperties();
        limitProps.setDefaultMaxTargets(999);
        limitProps.setAtomicMaxTargets(999);
        limitProps.setMaxRequestBytes(50_000_000);
        limitProps.setProposalTtl(Duration.ofHours(2));
        limitProps.setUnitDeadline(Duration.ofSeconds(30));
        assertThat(BulkLimitsResolver.maxTargets(limitProps, "op", ActionCollectionAtomicity.PER_ITEM)).isEqualTo(200);
        assertThat(BulkLimitsResolver.maxTargets(limitProps, "op", ActionCollectionAtomicity.ATOMIC)).isEqualTo(50);
        assertThat(BulkLimitsResolver.maxRequestBytes(limitProps, "op")).isEqualTo(8 * 1024 * 1024);
        assertThat(BulkLimitsResolver.proposalTtl(limitProps, "op")).isEqualTo(Duration.ofMinutes(15));
        assertThat(BulkLimitsResolver.unitDeadline(limitProps, "op")).isEqualTo(Duration.ofSeconds(5));
        assertThat(BulkLimitsResolver.unitDeadlineSeconds(limitProps, "op")).isEqualTo(5);

        // 6. Batch cancellation records remaining NOT_PROCESSED items via one appendItemResults batch call
        Fixture cancelFixture = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        cancelFixture.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
        cancelFixture.records.put(2L, new DomainRecord(2L, "v1", "DRAFT", 10));
        cancelFixture.records.put(3L, new DomainRecord(3L, "v1", "DRAFT", 10));
        cancelFixture.records.put(4L, new DomainRecord(4L, "v1", "DRAFT", 10));
        AtomicInteger batchAppendCalls = new AtomicInteger();
        AtomicInteger singleRecordCalls = new AtomicInteger();
        var countStore = new org.praxisplatform.bulk.spi.BulkExecutionStore() {
            @Override public ConfirmReservation reserveConfirmation(
                    String t, String r, String o, UUID p, String k, String a, String c,
                    String ow, Instant l, int mpt, int mg, Instant n) {
                return cancelFixture.store.reserveConfirmation(t, r, o, p, k, a, c, ow, l, mpt, mg, n);
            }
            @Override public long countActiveExecutions(String tenantScope) {
                return cancelFixture.store.countActiveExecutions(tenantScope);
            }
            @Override public void recordItemResult(UUID executionId, org.praxisplatform.bulk.model.StoredBulkExecutionItem item) {
                singleRecordCalls.incrementAndGet();
                cancelFixture.store.recordItemResult(executionId, item);
            }
            @Override public void appendItemResults(UUID executionId, List<org.praxisplatform.bulk.model.StoredBulkExecutionItem> items) {
                batchAppendCalls.incrementAndGet();
                cancelFixture.store.appendItemResults(executionId, items);
            }
            @Override public boolean updateExecution(
                    UUID id, BulkExecutionStatus s, BulkExecutionTotals tot,
                    List<org.praxisplatform.uischema.command.ResourceCommandMessage> d,
                    Long bj, Instant le, Instant up, Instant term) {
                return cancelFixture.store.updateExecution(id, s, tot, d, bj, le, up, term);
            }
            @Override public boolean syncReconciliationTotals(UUID id, BulkExecutionTotals tot, Instant up) {
                return cancelFixture.store.syncReconciliationTotals(id, tot, up);
            }
            @Override public Optional<StoredBulkExecution> findExecution(String t, String r, UUID id) {
                return cancelFixture.store.findExecution(t, r, id);
            }
            @Override public boolean isCancelRequested(UUID id) {
                return cancelFixture.store.isCancelRequested(id);
            }
            @Override public org.praxisplatform.uischema.dto.CursorPage<org.praxisplatform.bulk.model.StoredBulkExecutionItem>
                    findExecutionItems(String t, String r, UUID id, int sz, Integer a) {
                return cancelFixture.store.findExecutionItems(t, r, id, sz, a);
            }
            @Override public boolean markCancelRequested(String t, String r, UUID id, Instant n) {
                return cancelFixture.store.markCancelRequested(t, r, id, n);
            }
            @Override public int reconcileExpiredLeases(Instant lc, Instant n, int l) {
                return cancelFixture.store.reconcileExpiredLeases(lc, n, l);
            }
            @Override public int purgeTerminated(Instant tc, int l) {
                return cancelFixture.store.purgeTerminated(tc, l);
            }
        };
        BulkEditableFields cancelEditable = sampleEditableFields();
        SpringSyncBulkExecutor cancelExecutor = new SpringSyncBulkExecutor(
                cancelFixture.txManager, cancelFixture.store, countStore,
                new BulkAuthorizationGuard() {}, translator, cancelFixture.properties);
        DefaultBulkOperationEngine cancelEngine = new DefaultBulkOperationEngine(
                cancelFixture.store, countStore,
                key -> Optional.of(new BulkResourceBinding<>(
                        "hr.items", cancelFixture.recordsAdapter(),
                        (BulkIdentityCodec) BulkIdentityCodecs.longs(), cancelEditable, Map.of(), Map.of())),
                new BulkTenantScopeResolver() {
                    @Override public String currentTenantScope() { return "default"; }
                    @Override public String currentActor() { return "alice"; }
                },
                new BulkAuthorizationGuard() {},
                new DefaultBulkIntentRedactor(mapper),
                translator,
                List.of(cancelExecutor),
                cancelFixture.txManager, cancelFixture.properties, mapper, null, BulkMetricsRecorder.NOOP);

        BulkProposal cancelProp = cancelEngine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                List.of(
                                        new BulkTarget<>("1", "v1"),
                                        new BulkTarget<>("2", "v1"),
                                        new BulkTarget<>("3", "v1"),
                                        new BulkTarget<>("4", "v1")),
                                null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))
                )
        );
        cancelFixture.onUpdateCallback = id -> {
            if (Long.valueOf(1L).equals(id)) {
                cancelFixture.store.markCancelRequested("default", "hr.items",
                        findSingleRunningExecutionId(cancelFixture.store), Instant.now());
            }
        };
        BulkExecution cancelExec = cancelEngine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkConfirmationRequest(cancelProp.proposalId()),
                "batch-cancel"
        );
        assertThat(cancelExec.status()).isEqualTo(BulkExecutionStatus.CANCELLED);
        assertThat(cancelExec.totals().confirmed()).isEqualTo(1);
        assertThat(cancelExec.totals().notProcessed()).isEqualTo(3);
        assertThat(singleRecordCalls.get()).isEqualTo(1);
        assertThat(batchAppendCalls.get()).isEqualTo(1);
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void round4ContractReplayRequestBoundsPartialSyncAndMultiRuleSelect() throws Exception {
        // 1. Consumed proposal preserves idempotent replay even when @BulkOperation atomicity changes after rolling deploy
        Fixture f = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        f.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
        BulkProposal consumedProp = f.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("1", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))
                )
        );
        BulkExecution firstConfirm = f.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkConfirmationRequest(consumedProp.proposalId()),
                "rolling-idem-1"
        );
        BulkExecution replayedAfterDeploy = f.engine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.ATOMIC),
                new BulkConfirmationRequest(consumedProp.proposalId()),
                "rolling-idem-1"
        );
        assertThat(replayedAfterDeploy.executionId()).isEqualTo(firstConfirm.executionId());
        assertThat(replayedAfterDeploy.status()).isEqualTo(BulkExecutionStatus.COMPLETED);

        // 2. Ambient unrelated HTTP Content-Length in RequestContextHolder does not cause false BULK_REQUEST_TOO_LARGE on programmatic call
        f.properties.setMaxRequestBytes(2048);
        MockHttpServletRequest hugeOuterRequest = new MockHttpServletRequest() {
            @Override
            public long getContentLengthLong() {
                return 2_000_000L;
            }
        };
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(hugeOuterRequest));
        try {
            BulkProposal internalProp = f.engine.evaluateUniform(
                    ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                    new BulkUniformEvaluationRequest<>(
                            BulkExecutionMode.SYNC,
                            new BulkSelection<>(BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("1", "v2")), null, null),
                            List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("REVIEW")))
                    )
            );
            assertThat(internalProp.status()).isEqualTo(BulkProposalStatus.READY);
        } finally {
            RequestContextHolder.resetRequestAttributes();
        }

        // 3. persistPartialReconciliation falls back to syncReconciliationTotals when updateExecution returns false
        InMemoryBulkStore baseCrashStore = new InMemoryBulkStore();
        AtomicInteger calls = new AtomicInteger();
        AtomicInteger syncCalls = new AtomicInteger();
        var racingStore = new org.praxisplatform.bulk.spi.BulkExecutionStore() {
            @Override public ConfirmReservation reserveConfirmation(
                    String t, String r, String o, UUID p, String k, String a, String c,
                    String ow, Instant l, int mpt, int mg, Instant n) {
                return baseCrashStore.reserveConfirmation(t, r, o, p, k, a, c, ow, l, mpt, mg, n);
            }
            @Override public long countActiveExecutions(String tenantScope) {
                return baseCrashStore.countActiveExecutions(tenantScope);
            }
            @Override public void recordItemResult(UUID executionId, org.praxisplatform.bulk.model.StoredBulkExecutionItem item) {
                if (calls.incrementAndGet() == 2) {
                    baseCrashStore.reconcileExpiredLeases(Instant.now().plusSeconds(300), Instant.now().plusSeconds(300), 10);
                    throw new IllegalStateException("Simulated post-commit crash after external lease reconciliation");
                }
                baseCrashStore.recordItemResult(executionId, item);
            }
            @Override public void appendItemResults(UUID executionId, List<org.praxisplatform.bulk.model.StoredBulkExecutionItem> items) {
                baseCrashStore.appendItemResults(executionId, items);
            }
            @Override public boolean updateExecution(
                    UUID id, BulkExecutionStatus s, BulkExecutionTotals tot,
                    List<org.praxisplatform.uischema.command.ResourceCommandMessage> d,
                    Long bj, Instant le, Instant up, Instant term) {
                return baseCrashStore.updateExecution(id, s, tot, d, bj, le, up, term);
            }
            @Override public boolean syncReconciliationTotals(UUID id, BulkExecutionTotals tot, Instant up) {
                syncCalls.incrementAndGet();
                return baseCrashStore.syncReconciliationTotals(id, tot, up);
            }
            @Override public Optional<StoredBulkExecution> findExecution(String t, String r, UUID id) {
                return baseCrashStore.findExecution(t, r, id);
            }
            @Override public boolean isCancelRequested(UUID id) {
                return baseCrashStore.isCancelRequested(id);
            }
            @Override public org.praxisplatform.uischema.dto.CursorPage<org.praxisplatform.bulk.model.StoredBulkExecutionItem>
                    findExecutionItems(String t, String r, UUID id, int sz, Integer a) {
                return baseCrashStore.findExecutionItems(t, r, id, sz, a);
            }
            @Override public boolean markCancelRequested(String t, String r, UUID id, Instant n) {
                return baseCrashStore.markCancelRequested(t, r, id, n);
            }
            @Override public int reconcileExpiredLeases(Instant lc, Instant n, int l) {
                return baseCrashStore.reconcileExpiredLeases(lc, n, l);
            }
            @Override public int purgeTerminated(Instant tc, int l) {
                return baseCrashStore.purgeTerminated(tc, l);
            }
        };

        PraxisBulkProperties raceProps = new PraxisBulkProperties();
        RecordingTxManager raceTx = new RecordingTxManager();
        BulkDiagnosticTranslator raceTranslator = new DefaultBulkDiagnosticTranslator();
        Fixture donor = new Fixture(BulkIdentityCodecs.longs(), sampleEditableFields());
        donor.records.put(1L, new DomainRecord(1L, "v1", "DRAFT", 10));
        donor.records.put(2L, new DomainRecord(2L, "v1", "DRAFT", 10));
        SpringSyncBulkExecutor raceExec = new SpringSyncBulkExecutor(
                raceTx, baseCrashStore, racingStore, new BulkAuthorizationGuard() {}, raceTranslator, raceProps);
        BulkEditableFields raceEditable = sampleEditableFields();
        DefaultBulkOperationEngine raceEngine = new DefaultBulkOperationEngine(
                baseCrashStore,
                racingStore,
                key -> Optional.of(new BulkResourceBinding<>(
                        "hr.items", donor.recordsAdapter(), (BulkIdentityCodec) BulkIdentityCodecs.longs(), raceEditable, Map.of(), Map.of())),
                new BulkTenantScopeResolver() {
                    @Override public String currentTenantScope() { return "default"; }
                    @Override public String currentActor() { return "alice"; }
                },
                new BulkAuthorizationGuard() {},
                new DefaultBulkIntentRedactor(mapper),
                raceTranslator,
                List.of(raceExec),
                raceTx, raceProps, mapper, null, BulkMetricsRecorder.NOOP);

        BulkProposal raceProp = raceEngine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                List.of(new BulkTarget<>("1", "v1"), new BulkTarget<>("2", "v1")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("DONE")))
                )
        );
        assertThatThrownBy(() -> raceEngine.confirm(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkConfirmationRequest(raceProp.proposalId()),
                "crash-race"
        )).isInstanceOf(IllegalStateException.class);

        UUID raceExecId = ((org.praxisplatform.bulk.spi.BulkExecutionStore.ConfirmReservation.IdempotentReplay)
                baseCrashStore.reserveConfirmation(
                        "default", "hr.items", "hr.items.bulk.update",
                        UUID.fromString(raceProp.proposalId()), "crash-race",
                        "alice", null, "pod", Instant.now().plusSeconds(60), 10, 50, Instant.now()))
                .existingExecution().executionId();
        StoredBulkExecution raceSynced = baseCrashStore.findExecution("default", "hr.items", raceExecId).orElseThrow();
        assertThat(syncCalls.get()).isEqualTo(1);
        assertThat(raceSynced.status()).isEqualTo(BulkExecutionStatus.RECONCILIATION_REQUIRED);
        assertThat(raceSynced.totals().confirmed()).isEqualTo(1);
        assertThat(raceSynced.totals().unknown()).isEqualTo(1);
        assertThat(raceSynced.totals().pending()).isZero();

        // 4. selectIdentitiesSafely joins multiple distinct PraxisRuleViolationException messages
        f.selectException = new PraxisRuleViolationException(List.of(
                new SlotViolationDetail("RULE_1", "s1", "b1", null, DecisionStage.DOMAIN_DECISION,
                        RuleDecision.DENY, "status", "Primeira regra bloqueou.", null),
                new SlotViolationDetail("RULE_2", "s2", "b2", null, DecisionStage.DOMAIN_DECISION,
                        RuleDecision.DENY, "orgao", "Segunda regra bloqueou.", null)
        ));
        assertThatThrownBy(() -> f.engine.evaluateUniform(
                ctx("hr.items", "hr.items.bulk.update", BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM),
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("1", "v2")), null, null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("OK")))
                )
        ))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> {
                    assertThat(((BulkExecutionException) ex).errorCode()).isEqualTo("RULE_1");
                    assertThat(ex.getMessage()).contains("Primeira regra bloqueou.").contains("Segunda regra bloqueou.");
                });
    }

    private static UUID findSingleRunningExecutionId(InMemoryBulkStore store) {
        @SuppressWarnings("unchecked")
        Map<UUID, StoredBulkExecution> map = (Map<UUID, StoredBulkExecution>)
                org.springframework.test.util.ReflectionTestUtils.getField(store, "executions");
        return map.values().stream()
                .filter(e -> e.status() == BulkExecutionStatus.RUNNING)
                .map(StoredBulkExecution::executionId)
                .findFirst().orElseThrow();
    }

    private BulkOperationContext ctx(
            String resourceKey, String operationId, BulkMode mode, ActionCollectionAtomicity atomicity) {
        return ctx(resourceKey, operationId, mode, atomicity, "alice");
    }

    private BulkOperationContext ctx(
            String resourceKey, String operationId, BulkMode mode, ActionCollectionAtomicity atomicity, String actor) {
        return new BulkOperationContext(
                resourceKey,
                operationId,
                new CanonicalOperationRef("hr", operationId, "/items/bulk", "POST"),
                mode,
                atomicity,
                atomicity == ActionCollectionAtomicity.ATOMIC ? 50 : 200,
                "default",
                actor,
                "corr-1"
        );
    }

    static class DomainRecord {
        final Object id;
        String version;
        String status;
        int orgao;

        DomainRecord(Object id, String version, String status, int orgao) {
            this.id = id;
            this.version = version;
            this.status = status;
            this.orgao = orgao;
        }
    }

    static class RecordingTxManager extends AbstractPlatformTransactionManager {
        boolean lastReadOnly;
        boolean lastRollbackOnly;
        RuntimeException throwOnCommit;
        final List<Integer> propagations = new ArrayList<>();

        @Override protected Object doGetTransaction() throws TransactionException { return new Object(); }
        @Override protected void doBegin(Object tx, TransactionDefinition def) {
            lastReadOnly = def.isReadOnly();
            lastRollbackOnly = false;
            propagations.add(def.getPropagationBehavior());
        }
        @Override protected void doCommit(DefaultTransactionStatus status) {
            lastRollbackOnly = status.isRollbackOnly();
            if (throwOnCommit != null) {
                RuntimeException ex = throwOnCommit;
                throwOnCommit = null;
                throw ex;
            }
        }
        @Override protected void doRollback(DefaultTransactionStatus status) { lastRollbackOnly = true; }
    }

    class Fixture {
        final InMemoryBulkStore store = new InMemoryBulkStore();
        final PraxisBulkProperties properties = new PraxisBulkProperties();
        final RecordingTxManager txManager = new RecordingTxManager();
        final Map<Object, DomainRecord> records = new LinkedHashMap<>();
        final Map<String, BulkDomainCommandAdapter<Object>> commands = new LinkedHashMap<>();
        final Map<String, BulkAtomicCommandHandler<Object>> atomicHandlers = new LinkedHashMap<>();
        final AtomicInteger discardCalls = new AtomicInteger();
        final AtomicReference<Object> failRuleOnId = new AtomicReference<>();
        final List<Object> events = new ArrayList<>();
        String actor = "alice";
        Integer allowedReadOrg = null;
        Object failVersionOnId = null;
        boolean mutateVersionOnWrite = true;
        boolean throwOnReadFilter = false;
        RuntimeException selectException = null;
        final Map<Object, RuntimeException> targetGuardFailures = new LinkedHashMap<>();
        final Set<Object> deniedTargetIds = new HashSet<>();
        final List<Object> currentVersionCalls = new ArrayList<>();
        java.util.function.Consumer<Object> onUpdateCallback = id -> {};
        final DefaultBulkOperationEngine engine;
        final BulkMaintenanceService maintenanceService;
        private final BulkDomainResourceAdapter<Object, Map<String, Object>> adapterInstance;

        @SuppressWarnings({"unchecked", "rawtypes"})
        Fixture(BulkIdentityCodec<?, ?> codec, BulkEditableFields editableFields) {
            this.adapterInstance = new BulkDomainResourceAdapter<>() {
                @Override
                public Map<String, Object> readFilter(JsonNode node) {
                    if (throwOnReadFilter) {
                        throw new IllegalArgumentException("Invalid query filter");
                    }
                    return Map.of();
                }

                @Override
                public List<Object> selectBulkIdentities(
                        Map<String, Object> filter, Collection<Object> included, Collection<Object> excluded, int max) {
                    if (selectException != null) {
                        throw selectException;
                    }
                    Set<Object> exSet = excluded == null ? Set.of() : Set.copyOf(excluded);
                    if (included != null) {
                        return included.stream().filter(records::containsKey).filter(id -> !exSet.contains(id)).toList();
                    }
                    return records.keySet().stream().filter(id -> !exSet.contains(id)).limit(max).toList();
                }

                @Override
                public String currentVersion(Object id) {
                    currentVersionCalls.add(id);
                    if (Objects.equals(failVersionOnId, id)) {
                        throw new IllegalStateException("Simulated record read failure");
                    }
                    return records.get(id).version;
                }

                @Override
                public Candidate evaluate(
                        Object id, String expectedVersion, List<BulkFieldChange> changes,
                        ResourceMutationContext context, BulkEditableFields fields) {
                    DomainRecord rec = records.get(id);
                    if (!rec.version.equals(expectedVersion)) {
                        throw ResourceVersionPreconditionException.stale();
                    }
                    ObjectNode plan = mapper.createObjectNode();
                    for (BulkFieldChange c : changes) {
                        plan.set(c.field(), c.value() == null ? mapper.nullNode() : c.value());
                    }
                    return new Candidate(rec.version, mapper.createObjectNode().put("orgao", rec.orgao), plan);
                }

                @Override
                public void update(Object id, String expectedVersion, JsonNode candidate, ResourceMutationContext context) {
                    if (id.equals(failRuleOnId.get())) {
                        throw new PraxisRuleViolationException(new SlotViolationDetail(
                                "RULE_DENY", "slot", "bind", null, DecisionStage.DOMAIN_DECISION,
                                RuleDecision.DENY, "status", "Regra de negocio rejeitou.", null));
                    }
                    DomainRecord rec = records.get(id);
                    if (!rec.version.equals(expectedVersion)) {
                        throw ResourceVersionPreconditionException.stale();
                    }
                    rec.status = candidate.path("status").isNull() ? null : candidate.path("status").asText();
                    if (mutateVersionOnWrite) {
                        rec.version = "v" + (Integer.parseInt(rec.version.substring(1)) + 1);
                    }
                    onUpdateCallback.accept(id);
                }

                @Override
                public void discardEvaluationState() {
                    discardCalls.incrementAndGet();
                }
            };
            BulkDomainResourceAdapter<Object, Map<String, Object>> adapter = this.adapterInstance;

            BulkTenantScopeResolver tenantResolver = new BulkTenantScopeResolver() {
                @Override public String currentTenantScope() { return "default"; }
                @Override public String currentActor() { return actor; }
            };

            BulkAuthorizationGuard guard = new BulkAuthorizationGuard() {
                @Override
                public void checkItemsReadAllowed(
                        String tenantScope, String resourceKey, String operationId,
                        String ownerActor, String currentActor, List<StoredItemReadView> items) {
                    BulkAuthorizationGuard.super.checkItemsReadAllowed(
                            tenantScope, resourceKey, operationId, ownerActor, currentActor, items);
                    if (allowedReadOrg != null) {
                        for (var view : items) {
                            if (view.facts() != null && view.facts().has("orgao")
                                    && view.facts().get("orgao").asInt() != allowedReadOrg) {
                                throw BulkExecutionException.forbidden("Org mismatch in item facts");
                            }
                        }
                    }
                }

                @Override
                public boolean isTargetAllowed(BulkOperationContext context, Object domainId) {
                    RuntimeException failure = targetGuardFailures.get(domainId);
                    if (failure != null) {
                        throw failure;
                    }
                    return !deniedTargetIds.contains(domainId);
                }
            };

            BulkDiagnosticTranslator translator = new DefaultBulkDiagnosticTranslator();
            SpringSyncBulkExecutor syncExecutor = new SpringSyncBulkExecutor(
                    txManager, store, store, guard, translator, properties);

            engine = new DefaultBulkOperationEngine(
                    store,
                    store,
                    key -> "hr.items".equals(key)
                            ? Optional.of(new BulkResourceBinding(
                                    "hr.items", adapter, (BulkIdentityCodec) codec, editableFields, commands, atomicHandlers))
                            : Optional.empty(),
                    tenantResolver,
                    guard,
                    new DefaultBulkIntentRedactor(mapper),
                    translator,
                    List.of(syncExecutor),
                    txManager,
                    properties,
                    mapper,
                    events::add,
                    BulkMetricsRecorder.NOOP
            );
            maintenanceService = new BulkMaintenanceService(store, store, properties);
        }

        BulkDomainResourceAdapter<Object, Map<String, Object>> recordsAdapter() {
            return adapterInstance;
        }

        void seedActiveExecutionWithLease(String opId, String idempotencyKey, String proposalId, Instant lease) {
            Instant now = Instant.now();
            // Create a synthetic proposal first so reserveConfirmation creates RUNNING execution
            UUID dummyProposalId = UUID.randomUUID();
            store.saveProposal(
                    new org.praxisplatform.bulk.model.StoredBulkProposal(
                            dummyProposalId,
                            "default",
                            "hr.items",
                            opId,
                            new CanonicalOperationRef("hr", opId, "/items/bulk", "POST"),
                            BulkMode.UNIFORM_UPDATE,
                            BulkExecutionMode.SYNC,
                            ActionCollectionAtomicity.PER_ITEM,
                            BulkProposalStatus.READY,
                            "alice",
                            null,
                            1,
                            new BulkProposalTotals(1, 1, 1, 0),
                            mapper.createObjectNode(),
                            null,
                            List.of(),
                            List.of(),
                            now.minusSeconds(120),
                            now.plusSeconds(600),
                            null
                    ),
                    List.of()
            );
            store.reserveConfirmation(
                    "default", "hr.items", opId, dummyProposalId, idempotencyKey,
                    "alice", null, "pod-dead", lease, 0, 0, now.minusSeconds(120));
        }
    }
}
