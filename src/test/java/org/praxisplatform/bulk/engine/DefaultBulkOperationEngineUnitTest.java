package org.praxisplatform.bulk.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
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
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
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
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.transaction.TransactionSystemException;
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
import org.praxisplatform.uischema.concurrency.ResourceVersionPreconditionException;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;
import org.praxisplatform.uischema.service.base.ResourceMutationContext;
import org.springframework.http.HttpStatus;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;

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
        assertThat(atomicExec.totals().conflict()).isEqualTo(1);
        assertThat(atomicExec.totals().notProcessed()).isEqualTo(1);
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
        final DefaultBulkOperationEngine engine;
        final BulkMaintenanceService maintenanceService;
        private final BulkDomainResourceAdapter<Object, Map<String, Object>> adapterInstance;

        @SuppressWarnings({"unchecked", "rawtypes"})
        Fixture(BulkIdentityCodec<?, ?> codec, BulkEditableFields editableFields) {
            this.adapterInstance = new BulkDomainResourceAdapter<>() {
                @Override
                public Map<String, Object> readFilter(JsonNode node) {
                    return Map.of();
                }

                @Override
                public List<Object> selectBulkIdentities(
                        Map<String, Object> filter, Collection<Object> included, Collection<Object> excluded, int max) {
                    Set<Object> exSet = excluded == null ? Set.of() : Set.copyOf(excluded);
                    if (included != null) {
                        return included.stream().filter(records::containsKey).filter(id -> !exSet.contains(id)).toList();
                    }
                    return records.keySet().stream().filter(id -> !exSet.contains(id)).limit(max).toList();
                }

                @Override
                public String currentVersion(Object id) {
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
