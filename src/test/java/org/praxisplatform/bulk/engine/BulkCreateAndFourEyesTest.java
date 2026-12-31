package org.praxisplatform.bulk.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.praxisplatform.bulk.api.BulkExecutionException;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.bulk.autoconfig.PraxisBulkProperties;
import org.praxisplatform.bulk.model.StoredBulkProposal;
import org.praxisplatform.bulk.model.StoredBulkProposalItem;
import org.praxisplatform.bulk.model.WireIdType;
import org.praxisplatform.bulk.spi.BulkAuthorizationGuard;
import org.praxisplatform.bulk.spi.BulkDomainCreateAdapter;
import org.praxisplatform.bulk.spi.BulkResourceBinding;
import org.praxisplatform.bulk.spi.BulkTenantScopeResolver;
import org.praxisplatform.bulk.store.jdbc.BulkSqlDialect;
import org.praxisplatform.bulk.store.jdbc.JdbcBulkStore;
import org.praxisplatform.bulk.store.memory.InMemoryBulkStore;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.bulk.BulkApprovalPolicy;
import org.praxisplatform.uischema.bulk.BulkConfirmationRequest;
import org.praxisplatform.uischema.bulk.BulkCreateEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkCreateItem;
import org.praxisplatform.uischema.bulk.BulkDomainResourceAdapter;
import org.praxisplatform.uischema.bulk.BulkEditableFields;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkExecutionStatus;
import org.praxisplatform.uischema.bulk.BulkFieldChange;
import org.praxisplatform.uischema.bulk.BulkIdentityCodec;
import org.praxisplatform.uischema.bulk.BulkIdentityCodecs;
import org.praxisplatform.uischema.bulk.BulkItemResult;
import org.praxisplatform.uischema.bulk.BulkItemStatus;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposal;
import org.praxisplatform.uischema.bulk.BulkProposalItemResult;
import org.praxisplatform.uischema.bulk.BulkProposalStatus;
import org.praxisplatform.uischema.bulk.BulkProposalTotals;
import org.praxisplatform.uischema.command.ResourceCommandErrorCategory;
import org.praxisplatform.uischema.command.ResourceCommandMessage;
import org.praxisplatform.uischema.dto.CursorPage;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;
import org.praxisplatform.uischema.service.base.ResourceMutationContext;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.web.server.ResponseStatusException;

@Tag("unit")
class BulkCreateAndFourEyesTest {

    private final ObjectMapper mapper = JsonMapper.builder()
            .addModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .build();

    @Test
    void h2V2MigrationEnforcesConstraintsAndSupportsFullBulkCreateFourEyesAndImmediatePlanPurge() {
        H2Fixture f = new H2Fixture("bulk_create_four_eyes");
        assertThat(f.migrationsExecuted).isEqualTo(2);

        // Verify CHECK constraint rejects unknown mode and invalid approval_policy
        assertThatThrownBy(() -> f.jdbc.update(
                "INSERT INTO praxis_bulk_proposal (proposal_id, tenant_scope, resource_key, operation_id, "
                        + "operation_ref_json, mode, execution_mode, atomicity, status, actor, target_count, "
                        + "totals_json, redacted_intent_json, diagnostics_json, evidence_json, created_at, expires_at, approval_policy) "
                        + "VALUES ('p-bad', 't1', 'hr.people', 'op', '{}', 'UNKNOWN_MODE', 'SYNC', 'PER_ITEM', 'READY', "
                        + "'alice', 1, '{}', '{}', '[]', '[]', CURRENT_TIMESTAMP, DATEADD('MINUTE', 10, CURRENT_TIMESTAMP), 'SINGLE_OWNER')"))
                .isInstanceOf(DataIntegrityViolationException.class);
        assertThatThrownBy(() -> f.jdbc.update(
                "INSERT INTO praxis_bulk_proposal (proposal_id, tenant_scope, resource_key, operation_id, "
                        + "operation_ref_json, mode, execution_mode, atomicity, status, actor, target_count, "
                        + "totals_json, redacted_intent_json, diagnostics_json, evidence_json, created_at, expires_at, approval_policy) "
                        + "VALUES ('p-bad2', 't1', 'hr.people', 'op', '{}', 'BULK_CREATE', 'SYNC', 'PER_ITEM', 'READY', "
                        + "'alice', 1, '{}', '{}', '[]', '[]', CURRENT_TIMESTAMP, DATEADD('MINUTE', 10, CURRENT_TIMESTAMP), 'INVALID_POLICY')"))
                .isInstanceOf(DataIntegrityViolationException.class);

        // 1. Evaluate 200 items with 1 invalid item -> strict READY keeps proposal BLOCKED and stores zero plan_json
        List<BulkCreateItem<Map<String, Object>>> batchWithError = new ArrayList<>();
        for (int i = 0; i < 200; i++) {
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("nome", i == 5 ? "" : "Maria Silva " + i);
            payload.put("cpf", "123.456.789-01");
            payload.put("email", "maria" + i + "@gov.br");
            batchWithError.add(BulkCreateItem.ofRow(i, payload));
        }

        BulkOperationContext evalCtx = createContext("t1", "alice", ActionCollectionAtomicity.PER_ITEM, BulkApprovalPolicy.FOUR_EYES);
        f.setActor("t1", "alice");
        f.properties.getOperations().put("hr.people.bulk.create", overrideWithBytes(1_048_576));

        BulkProposal blockedProposal = f.engine.evaluateCreate(
                evalCtx,
                new BulkCreateEvaluationRequest<>(BulkExecutionMode.SYNC, batchWithError)
        );
        assertThat(blockedProposal.status()).isEqualTo(BulkProposalStatus.BLOCKED);
        assertThat(blockedProposal.approvalPolicy()).isEqualTo(BulkApprovalPolicy.FOUR_EYES);
        assertThat(blockedProposal.totals().executable()).isEqualTo(199);
        assertThat(blockedProposal.totals().blocked()).isEqualTo(1);
        // Evaluation transaction for BULK_CREATE uses setReadOnly(false) + setRollbackOnly() without invoking create()
        assertThat(f.txManager.lastReadOnly).isFalse();
        assertThat(f.txManager.lastRollbackOnly).isTrue();
        assertThat(f.createdRecords).isEmpty();

        // BLOCKED proposal must not persist plan_json on any item
        Integer nonNullPlansForBlocked = f.jdbc.queryForObject(
                "SELECT COUNT(*) FROM praxis_bulk_proposal_item WHERE proposal_id = ? AND plan_json IS NOT NULL",
                Integer.class,
                blockedProposal.proposalId()
        );
        assertThat(nonNullPlansForBlocked).isZero();

        // Attempting to confirm a BLOCKED proposal fails with 409 BULK_PROPOSAL_BLOCKED (even by second approver)
        BulkOperationContext bobCtx = createContext("t1", "bob", ActionCollectionAtomicity.PER_ITEM, BulkApprovalPolicy.FOUR_EYES);
        assertThatThrownBy(() -> f.engine.confirm(
                bobCtx, new BulkConfirmationRequest(blockedProposal.proposalId()), "idem-blocked"))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> {
                    BulkExecutionException be = (BulkExecutionException) ex;
                    assertThat(be.status()).isEqualTo(HttpStatus.CONFLICT);
                    assertThat(be.errorCode()).isEqualTo("BULK_PROPOSAL_BLOCKED");
                });

        // 2. Fix item 5 and re-evaluate -> READY with PT24H TTL for FOUR_EYES
        batchWithError.set(5, BulkCreateItem.ofRow(5, Map.of(
                "nome", "Maria Silva 5",
                "cpf", "123.456.789-01",
                "email", "maria5@gov.br"
        )));
        BulkProposal readyProposal = f.engine.evaluateCreate(
                evalCtx,
                new BulkCreateEvaluationRequest<>(BulkExecutionMode.SYNC, batchWithError)
        );
        assertThat(readyProposal.status()).isEqualTo(BulkProposalStatus.READY);
        assertThat(readyProposal.approvalPolicy()).isEqualTo(BulkApprovalPolicy.FOUR_EYES);
        assertThat(Duration.between(readyProposal.createdAt(), readyProposal.expiresAt()))
                .isEqualTo(Duration.ofHours(24));

        // 3. Creator (alice) cannot confirm her own FOUR_EYES proposal -> 403 FORBIDDEN, proposal remains unconsumed
        assertThatThrownBy(() -> f.engine.confirm(
                evalCtx, new BulkConfirmationRequest(readyProposal.proposalId()), "idem-self"))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> {
                    BulkExecutionException be = (BulkExecutionException) ex;
                    assertThat(be.status()).isEqualTo(HttpStatus.FORBIDDEN);
                    assertThat(be.errorCode()).isEqualTo("BULK_FORBIDDEN");
                });
        assertThat(f.store.findProposal("t1", "hr.people", UUID.fromString(readyProposal.proposalId()))
                .orElseThrow().consumedAt()).isNull();

        // 4. Reviewer (bob, same tenantScope) can inspect the FOUR_EYES proposal before approving
        f.setActor("t1", "bob");
        BulkProposal inspectedByBob = f.engine.getProposal("hr.people", UUID.fromString(readyProposal.proposalId()));
        assertThat(inspectedByBob.proposalId()).isEqualTo(readyProposal.proposalId());
        CursorPage<BulkProposalItemResult<Object>> bobPreview = f.engine.getProposalResults(
                "hr.people", UUID.fromString(readyProposal.proposalId()), 5, null);
        assertThat(bobPreview.content()).hasSize(5);
        assertThat(bobPreview.content().getFirst().id()).isEqualTo("row:0");

        // 5. Approver (bob) confirms -> 200 items created, created_wire_id stored, plan_json & shared_plan_json purged immediately
        BulkExecution execution = f.engine.confirm(
                bobCtx, new BulkConfirmationRequest(readyProposal.proposalId()), "idem-ok");
        assertThat(execution.status()).isEqualTo(BulkExecutionStatus.COMPLETED);
        assertThat(execution.mode()).isEqualTo(BulkMode.BULK_CREATE);
        assertThat(execution.totals().confirmed()).isEqualTo(200);
        assertThat(f.createdRecords).hasSize(200);

        // Idempotent replay by approver returns the exact same execution without creating duplicate rows
        BulkExecution replay = f.engine.confirm(
                bobCtx, new BulkConfirmationRequest(readyProposal.proposalId()), "idem-ok");
        assertThat(replay.executionId()).isEqualTo(execution.executionId());
        assertThat(f.createdRecords).hasSize(200);

        // Raw SQL check: plan_json & shared_plan_json immediately purged on consumption
        Integer remainingPlans = f.jdbc.queryForObject(
                "SELECT COUNT(*) FROM praxis_bulk_proposal_item WHERE proposal_id = ? AND plan_json IS NOT NULL",
                Integer.class,
                readyProposal.proposalId()
        );
        Integer remainingShared = f.jdbc.queryForObject(
                "SELECT COUNT(*) FROM praxis_bulk_proposal WHERE proposal_id = ? AND shared_plan_json IS NOT NULL",
                Integer.class,
                readyProposal.proposalId()
        );
        assertThat(remainingPlans).isZero();
        assertThat(remainingShared).isZero();

        // 6. Verify receipt authorization: both approver (bob) and creator (alice) can read, third actor (charlie) gets 403, other tenant gets 404
        UUID execUuid = UUID.fromString(execution.executionId());
        f.setActor("t1", "bob");
        assertThat(f.engine.getExecution("hr.people", execUuid).status()).isEqualTo(BulkExecutionStatus.COMPLETED);
        CursorPage<BulkItemResult<Object>> bobItems = f.engine.getExecutionResults("hr.people", execUuid, 3, null);
        assertThat(bobItems.content()).extracting(BulkItemResult::id).containsExactly("row:0", "row:1", "row:2");
        assertThat(bobItems.content()).extracting(BulkItemResult::createdId).containsExactly("1000", "1001", "1002");

        f.setActor("t1", "alice");
        assertThat(f.engine.getExecution("hr.people", execUuid).status()).isEqualTo(BulkExecutionStatus.COMPLETED);
        CursorPage<BulkItemResult<Object>> aliceItems = f.engine.getExecutionResults("hr.people", execUuid, 2, null);
        assertThat(aliceItems.content()).extracting(BulkItemResult::createdId).containsExactly("1000", "1001");

        f.setActor("t1", "charlie");
        assertThatThrownBy(() -> f.engine.getExecution("hr.people", execUuid))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.FORBIDDEN));
        assertThatThrownBy(() -> f.engine.getExecutionResults("hr.people", execUuid, 10, null))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.FORBIDDEN));

        f.setActor("t2", "alice");
        assertThatThrownBy(() -> f.engine.getExecution("hr.people", execUuid))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.NOT_FOUND));

        // 7. Even after the consumed proposal row is purged, creator (alice) can STILL read the execution receipt via proposal_actor
        int purgedProposals = f.store.purgeExpiredProposals(Instant.now().plusSeconds(1), Instant.now().plusSeconds(1), 100);
        assertThat(purgedProposals).isGreaterThanOrEqualTo(1);
        assertThat(f.store.findProposal("t1", "hr.people", UUID.fromString(readyProposal.proposalId()))).isEmpty();

        f.setActor("t1", "alice");
        assertThat(f.engine.getExecution("hr.people", execUuid).executionId()).isEqualTo(execution.executionId());
        assertThat(f.engine.getExecutionResults("hr.people", execUuid, 2, null).content()).hasSize(2);
    }

    @Test
    void piiIsRedactedFromRedactedIntentFactsAndDiagnosticsAndPurgedOnExpirationAndCancellation() {
        H2Fixture f = new H2Fixture("bulk_pii_redaction");
        f.setActor("t1", "alice");
        f.leakPiiInFactsAndErrors = true;

        BulkOperationContext ctx = createContext("t1", "alice", ActionCollectionAtomicity.PER_ITEM, BulkApprovalPolicy.SINGLE_OWNER);
        BulkProposal blocked = f.engine.evaluateCreate(
                ctx,
                new BulkCreateEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        List.of(
                                BulkCreateItem.ofRow(0, Map.of(
                                        "nome", "Ana Carolina",
                                        "cpf", "123.456.789-01",
                                        "email", "ana@gov.br",
                                        "telefone", "(21) 99876-5432"
                                )),
                                BulkCreateItem.ofRow(1, Map.of(
                                        "nome", "",
                                        "cpf", "987.654.321-00",
                                        "email", "joao@gov.br",
                                        "telefone", "(11) 91234-5678"
                                ))
                        )
                )
        );
        assertThat(blocked.status()).isEqualTo(BulkProposalStatus.BLOCKED);

        // Inspect raw SQL columns: zero PII in redacted_intent_json, facts_json, diagnostics_json
        String redactedIntent = f.jdbc.queryForObject(
                "SELECT redacted_intent_json FROM praxis_bulk_proposal WHERE proposal_id = ?",
                String.class, blocked.proposalId());
        String proposalDiags = f.jdbc.queryForObject(
                "SELECT diagnostics_json FROM praxis_bulk_proposal WHERE proposal_id = ?",
                String.class, blocked.proposalId());
        List<String> itemFacts = f.jdbc.queryForList(
                "SELECT facts_json FROM praxis_bulk_proposal_item WHERE proposal_id = ? ORDER BY ordinal",
                String.class, blocked.proposalId());
        List<String> itemDiags = f.jdbc.queryForList(
                "SELECT diagnostics_json FROM praxis_bulk_proposal_item WHERE proposal_id = ? ORDER BY ordinal",
                String.class, blocked.proposalId());

        String allPersisted = String.join("\n",
                String.valueOf(redactedIntent),
                String.valueOf(proposalDiags),
                String.valueOf(itemFacts),
                String.valueOf(itemDiags));

        assertThat(allPersisted).doesNotContain(
                "Ana Carolina",
                "123.456.789-01",
                "987.654.321-00",
                "12345678901",
                "ana@gov.br",
                "joao@gov.br",
                "99876-5432",
                "91234-5678",
                "001234-5"
        );
        // Non-PII authorization scope fact ("orgao": 7) and safe field names are preserved
        assertThat(redactedIntent).contains("\"cpf\"", "\"email\"", "\"nome\"", "\"telefone\"");
        assertThat(itemFacts.getFirst()).contains("\"orgao\":7").doesNotContain("cpf", "nome", "email");
        assertThat(itemDiags.get(1)).contains("[REDACTED]");

        // Expiration immediately purges plan_json and shared_plan_json on expired confirm attempt AND expired read
        Instant past = Instant.now().minusSeconds(120);
        UUID expiredPropId = UUID.randomUUID();
        f.store.saveProposal(
                new StoredBulkProposal(
                        expiredPropId,
                        "t1",
                        "hr.people",
                        "hr.people.bulk.create",
                        new CanonicalOperationRef("hr", "hr.people.bulk.create", "/api/people/bulk/create", "POST"),
                        BulkMode.BULK_CREATE,
                        BulkExecutionMode.SYNC,
                        ActionCollectionAtomicity.PER_ITEM,
                        BulkProposalStatus.READY,
                        "alice",
                        null,
                        1,
                        new BulkProposalTotals(1, 1, 1, 0),
                        mapper.createObjectNode().put("mode", "BULK_CREATE"),
                        mapper.createObjectNode().put("sharedSensitive", "secret-val"),
                        List.of(),
                        List.of(),
                        past.minusSeconds(60),
                        past,
                        null,
                        BulkApprovalPolicy.SINGLE_OWNER
                ),
                List.of(new StoredBulkProposalItem(
                        expiredPropId, 0, "row:0", WireIdType.STRING, null,
                        BulkProposalItemResult.Decision.EXECUTABLE,
                        mapper.createObjectNode().put("cpf", "123.456.789-01"), null, List.of()))
        );
        assertThatThrownBy(() -> f.engine.confirm(ctx, new BulkConfirmationRequest(expiredPropId.toString()), "idem-exp"))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.GONE));
        assertThat(f.jdbc.queryForObject(
                "SELECT shared_plan_json FROM praxis_bulk_proposal WHERE proposal_id = ?",
                String.class, expiredPropId.toString())).isNull();
        assertThat(f.jdbc.queryForObject(
                "SELECT plan_json FROM praxis_bulk_proposal_item WHERE proposal_id = ? AND ordinal = 0",
                String.class, expiredPropId.toString())).isNull();

        // Cancellation immediately purges plan_json and shared_plan_json
        UUID cancelPropId = UUID.randomUUID();
        Instant now = Instant.now();
        f.store.saveProposal(
                new StoredBulkProposal(
                        cancelPropId,
                        "t1",
                        "hr.people",
                        "hr.people.bulk.create",
                        new CanonicalOperationRef("hr", "hr.people.bulk.create", "/api/people/bulk/create", "POST"),
                        BulkMode.BULK_CREATE,
                        BulkExecutionMode.SYNC,
                        ActionCollectionAtomicity.PER_ITEM,
                        BulkProposalStatus.READY,
                        "alice",
                        null,
                        1,
                        new BulkProposalTotals(1, 1, 1, 0),
                        mapper.createObjectNode().put("mode", "BULK_CREATE"),
                        mapper.createObjectNode().put("sharedSensitive", "secret-cancel"),
                        List.of(),
                        List.of(),
                        now,
                        now.plusSeconds(600),
                        null,
                        BulkApprovalPolicy.SINGLE_OWNER
                ),
                List.of(new StoredBulkProposalItem(
                        cancelPropId, 0, "row:0", WireIdType.STRING, null,
                        BulkProposalItemResult.Decision.EXECUTABLE,
                        mapper.createObjectNode().put("cpf", "123.456.789-01"), null, List.of()))
        );
        var reserved = (org.praxisplatform.bulk.spi.BulkExecutionStore.ConfirmReservation.Reserved)
                f.store.reserveConfirmation("t1", "hr.people", "hr.people.bulk.create", cancelPropId,
                        "idem-cancel", "alice", null, "pod-1", now.plusSeconds(300), 10, 50, now);
        f.engine.cancelExecution("hr.people", reserved.execution().executionId());
        assertThat(f.jdbc.queryForObject(
                "SELECT shared_plan_json FROM praxis_bulk_proposal WHERE proposal_id = ?",
                String.class, cancelPropId.toString())).isNull();
        assertThat(f.jdbc.queryForObject(
                "SELECT plan_json FROM praxis_bulk_proposal_item WHERE proposal_id = ? AND ordinal = 0",
                String.class, cancelPropId.toString())).isNull();
    }

    @Test
    void atomicBulkCreateRollsBackAndLimitsRespectOperationOverridesAndFourEyesTtl() throws Exception {
        H2Fixture f = new H2Fixture("bulk_create_atomic_limits");
        f.setActor("t1", "alice");

        // 1. BulkLimitsResolver: fourEyesProposalTtl default PT24H + OperationOverride + maxRequestBytes override
        PraxisBulkProperties props = new PraxisBulkProperties();
        assertThat(BulkLimitsResolver.proposalTtl(props, "op.a", BulkApprovalPolicy.SINGLE_OWNER))
                .isEqualTo(Duration.ofMinutes(10));
        assertThat(BulkLimitsResolver.proposalTtl(props, "op.a", BulkApprovalPolicy.FOUR_EYES))
                .isEqualTo(Duration.ofHours(24));

        PraxisBulkProperties.OperationOverride override = new PraxisBulkProperties.OperationOverride();
        override.setFourEyesProposalTtl(Duration.ofHours(48));
        override.setMaxRequestBytes(1_048_576);
        props.getOperations().put("op.a", override);

        assertThat(BulkLimitsResolver.proposalTtl(props, "op.a", BulkApprovalPolicy.FOUR_EYES))
                .isEqualTo(Duration.ofHours(48));
        assertThat(BulkLimitsResolver.maxRequestBytes(props, "op.a")).isEqualTo(1_048_576);
        assertThat(BulkLimitsResolver.maxRequestBytes(props, "op.other")).isEqualTo(131_072);

        // 2. Duplicate clientItemId rejected at protocol contract construction
        BulkOperationContext atomicCtx = createContext("t1", "alice", ActionCollectionAtomicity.ATOMIC, BulkApprovalPolicy.SINGLE_OWNER);
        assertThatThrownBy(() -> new BulkCreateEvaluationRequest<>(
                BulkExecutionMode.SYNC,
                List.of(
                        BulkCreateItem.ofRow(0, Map.of("nome", "A")),
                        BulkCreateItem.ofRow(0, Map.of("nome", "B"))
                )
        )).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Duplicate");

        // 3. Per-operation maxRequestBytes = 1_048_576 allows 250KB payload on configured op while default rejects it
        String largePadding = "x".repeat(220_000);
        BulkCreateEvaluationRequest<Map<String, Object>> largeReq = new BulkCreateEvaluationRequest<>(
                BulkExecutionMode.SYNC,
                List.of(BulkCreateItem.ofRow(0, Map.of("nome", "Valid", "obs", largePadding)))
        );
        // Without override -> rejected at 131_072 default
        assertThatThrownBy(() -> f.engine.evaluateCreate(atomicCtx, largeReq))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).errorCode()).isEqualTo("BULK_REQUEST_TOO_LARGE"));

        // With OperationOverride(1_048_576) -> accepted
        f.properties.getOperations().put("hr.people.bulk.create", overrideWithBytes(1_048_576));
        BulkProposal largeAccepted = f.engine.evaluateCreate(atomicCtx, largeReq);
        assertThat(largeAccepted.status()).isEqualTo(BulkProposalStatus.READY);

        // 4. ATOMIC BULK_CREATE rollback when 2nd item fails during commit
        f.failCreateOnName = "FAIL_ON_COMMIT";
        BulkProposal atomicProp = f.engine.evaluateCreate(
                atomicCtx,
                new BulkCreateEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        List.of(
                                BulkCreateItem.ofRow(0, Map.of("nome", "First")),
                                BulkCreateItem.ofRow(1, Map.of("nome", "FAIL_ON_COMMIT"))
                        )
                )
        );
        assertThat(atomicProp.status()).isEqualTo(BulkProposalStatus.READY);
        BulkExecution atomicExec = f.engine.confirm(
                atomicCtx, new BulkConfirmationRequest(atomicProp.proposalId()), "idem-atomic-fail");
        assertThat(atomicExec.status()).isEqualTo(BulkExecutionStatus.COMPLETED_WITH_ERRORS);
        assertThat(f.txManager.lastRollbackOnly).isTrue();
        List<BulkItemResult<Object>> atomicItems = f.engine.getExecutionResults(
                "hr.people", UUID.fromString(atomicExec.executionId()), 10, null).content();
        assertThat(atomicItems).hasSize(2);
        assertThat(atomicItems.get(0).status()).isEqualTo(BulkItemStatus.NOT_PROCESSED);
        assertThat(atomicItems.get(0).createdId()).isNull();
        assertThat(atomicItems.get(1).status()).isEqualTo(BulkItemStatus.CONFLICT);
        assertThat(atomicItems.get(1).createdId()).isNull();

        // 5. Verify PostgreSQL and H2 V2 migration files exist and have symmetric DDL statements
        String pgV2 = Files.readString(Path.of("src/main/resources/db/bulk/migration/postgresql/V2__bulk_create_and_four_eyes.sql"), StandardCharsets.UTF_8);
        String h2V2 = Files.readString(Path.of("src/main/resources/db/bulk/migration/h2/V2__bulk_create_and_four_eyes.sql"), StandardCharsets.UTF_8);
        assertThat(pgV2).contains("BULK_CREATE", "approval_policy", "created_wire_id", "proposal_actor");
        assertThat(h2V2).contains("BULK_CREATE", "approval_policy", "created_wire_id", "proposal_actor");
    }

    @Test
    void fourEyesPreservesHostGuardOverridesRejectsWhitespaceSelfApprovalAndBlankActors() {
        AtomicReference<Boolean> readAllowed = new AtomicReference<>(false);
        AtomicReference<Boolean> confirmAllowed = new AtomicReference<>(false);
        AtomicInteger readChecks = new AtomicInteger();
        AtomicInteger confirmChecks = new AtomicInteger();

        // Host guard overriding ONLY the 5-arg legacy checkReadAllowed / checkConfirmAllowed hooks
        BulkAuthorizationGuard hostGuard = new BulkAuthorizationGuard() {
            @Override
            public void checkReadAllowed(
                    String tenantScope, String resourceKey, String operationId, String ownerActor, String currentActor
            ) {
                readChecks.incrementAndGet();
                if (!Boolean.TRUE.equals(readAllowed.get())) {
                    throw BulkExecutionException.forbidden("Missing host read authority.");
                }
                BulkAuthorizationGuard.super.checkReadAllowed(
                        tenantScope, resourceKey, operationId, ownerActor, currentActor);
            }

            @Override
            public void checkConfirmAllowed(
                    String tenantScope, String resourceKey, String operationId, String ownerActor, String currentActor
            ) {
                confirmChecks.incrementAndGet();
                if (!Boolean.TRUE.equals(confirmAllowed.get())) {
                    throw BulkExecutionException.forbidden("Missing host confirm authority.");
                }
                BulkAuthorizationGuard.super.checkConfirmAllowed(
                        tenantScope, resourceKey, operationId, ownerActor, currentActor);
            }
        };

        // 1. FOUR_EYES proposal read MUST invoke host checkReadAllowed (no bypass!)
        assertThatThrownBy(() -> hostGuard.checkProposalReadAllowed(
                "t1", "hr.people", "hr.people.bulk.create", "alice", "bob", BulkApprovalPolicy.FOUR_EYES))
                .isInstanceOf(BulkExecutionException.class)
                .hasMessageContaining("Missing host read authority");
        assertThat(readChecks.get()).isEqualTo(1);

        // 2. FOUR_EYES confirm MUST invoke host checkConfirmAllowed when actor != owner (no bypass!)
        assertThatThrownBy(() -> hostGuard.checkConfirmAllowed(
                "t1", "hr.people", "hr.people.bulk.create", "alice", "bob", BulkApprovalPolicy.FOUR_EYES))
                .isInstanceOf(BulkExecutionException.class)
                .hasMessageContaining("Missing host confirm authority");
        assertThat(confirmChecks.get()).isEqualTo(1);

        // 3. When host grants authorities, bob succeeds while whitespace-padded " alice " is still rejected
        readAllowed.set(true);
        confirmAllowed.set(true);
        hostGuard.checkProposalReadAllowed(
                "t1", "hr.people", "hr.people.bulk.create", "alice", "bob", BulkApprovalPolicy.FOUR_EYES);
        hostGuard.checkConfirmAllowed(
                "t1", "hr.people", "hr.people.bulk.create", "alice", "bob", BulkApprovalPolicy.FOUR_EYES);

        assertThatThrownBy(() -> hostGuard.checkConfirmAllowed(
                "t1", "hr.people", "hr.people.bulk.create", "alice", " alice ", BulkApprovalPolicy.FOUR_EYES))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.FORBIDDEN));

        // 4. Null/blank actors fail closed across all read/confirm hooks
        assertThatThrownBy(() -> hostGuard.checkProposalReadAllowed(
                "t1", "hr.people", "hr.people.bulk.create", "alice", "   ", BulkApprovalPolicy.FOUR_EYES))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.FORBIDDEN));
        assertThatThrownBy(() -> hostGuard.checkExecutionReadAllowed(
                "t1", "hr.people", "hr.people.bulk.create", null, null, null))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.FORBIDDEN));

        // 5. BulkOperationContext trims actor and engine rejects whitespace-padded creator on FOUR_EYES
        H2Fixture f = new H2Fixture("bulk_four_eyes_whitespace");
        BulkOperationContext aliceCtx = createContext("t1", "alice", ActionCollectionAtomicity.PER_ITEM, BulkApprovalPolicy.FOUR_EYES);
        BulkProposal proposal = f.engine.evaluateCreate(
                aliceCtx,
                new BulkCreateEvaluationRequest<>(BulkExecutionMode.SYNC, List.of(BulkCreateItem.ofRow(0, Map.of("nome", "Ana"))))
        );
        BulkOperationContext paddedAliceCtx = createContext("t1", " alice ", ActionCollectionAtomicity.PER_ITEM, BulkApprovalPolicy.FOUR_EYES);
        assertThat(paddedAliceCtx.actor()).isEqualTo("alice");
        assertThatThrownBy(() -> f.engine.confirm(paddedAliceCtx, new BulkConfirmationRequest(proposal.proposalId()), "idem-pad"))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.FORBIDDEN));
    }

    @Test
    void purgeExpiredProposalsPreservesPlansOfActiveInFlightExecutionsInJdbcAndMemoryStores() {
        H2Fixture f = new H2Fixture("bulk_inflight_plan_retention");
        InMemoryBulkStore memoryStore = new InMemoryBulkStore();
        Instant t0 = Instant.now();

        for (boolean useMemory : new boolean[]{false, true}) {
            var proposalStore = useMemory ? memoryStore : f.store;
            var executionStore = useMemory ? memoryStore : f.store;
            UUID propId = UUID.randomUUID();
            proposalStore.saveProposal(
                    new StoredBulkProposal(
                            propId, "t1", "hr.people", "hr.people.bulk.create",
                            new CanonicalOperationRef("hr", "hr.people.bulk.create", "/api/people/bulk/create", "POST"),
                            BulkMode.BULK_CREATE, BulkExecutionMode.SYNC, ActionCollectionAtomicity.PER_ITEM,
                            BulkProposalStatus.READY, "alice", null, 1,
                            new BulkProposalTotals(1, 1, 1, 0),
                            mapper.createObjectNode().put("mode", "BULK_CREATE"),
                            mapper.createObjectNode().put("shared", "active-plan"),
                            List.of(), List.of(), t0, t0.plusSeconds(600), null, BulkApprovalPolicy.FOUR_EYES
                    ),
                    List.of(new StoredBulkProposalItem(
                            propId, 0, "row:0", WireIdType.STRING, null,
                            BulkProposalItemResult.Decision.EXECUTABLE,
                            mapper.createObjectNode().put("nome", "InFlight"), null, List.of()))
            );

            var reserved = (org.praxisplatform.bulk.spi.BulkExecutionStore.ConfirmReservation.Reserved)
                    executionStore.reserveConfirmation("t1", "hr.people", "hr.people.bulk.create", propId,
                            "idem-inflight-" + useMemory, "bob", null, "pod-1", t0.plusSeconds(300), 10, 50, t0.plusSeconds(1));

            // Maintenance runs while execution is still RUNNING -> plan_json and shared_plan_json MUST survive
            proposalStore.purgeExpiredProposals(t0.plusSeconds(2), t0.minusSeconds(3600), 100);
            assertThat(proposalStore.findProposal("t1", "hr.people", propId).orElseThrow().sharedPlan()).isNotNull();
            assertThat(proposalStore.findProposalItemsByDecision(
                    propId, BulkProposalItemResult.Decision.EXECUTABLE, null, 10).getFirst().plan()).isNotNull();

            // Once execution reaches terminal COMPLETED, maintenance purges any lingering plans immediately
            executionStore.updateExecution(
                    reserved.execution().executionId(),
                    BulkExecutionStatus.COMPLETED,
                    new org.praxisplatform.uischema.bulk.BulkExecutionTotals(1, 0, 1, 0, 0, 0, 0, 0, 0),
                    List.of(), null, null, t0.plusSeconds(3), t0.plusSeconds(3)
            );
            proposalStore.purgeExpiredProposals(t0.plusSeconds(4), t0.minusSeconds(3600), 100);
            assertThat(proposalStore.findProposal("t1", "hr.people", propId).orElseThrow().sharedPlan()).isNull();
            assertThat(proposalStore.findProposalItemsByDecision(
                    propId, BulkProposalItemResult.Decision.EXECUTABLE, null, 10).getFirst().plan()).isNull();
        }
    }

    @Test
    void defaultBulkIntentRedactorScrubsUnformattedIdentifiersCompoundKeysAndNestedMetadataWhileKeepingSafeText() {
        DefaultBulkIntentRedactor redactor = new DefaultBulkIntentRedactor(mapper);
        BulkOperationContext ctx = createContext("t1", "alice", ActionCollectionAtomicity.PER_ITEM, BulkApprovalPolicy.SINGLE_OWNER);

        JsonNode rawFacts = mapper.createObjectNode()
                .put("orgao", 7)
                .put("exceptionCode", "ERR_42")
                .put("nomeServidor", "Maria da Silva")
                .put("numrg", "12.345.678-9")
                .put("racaCor", "PARDA")
                .put("gSanguineo", "O+")
                .put("numPis", "120.34567.89-0")
                .put("pisPasep", "12034567890")
                .put("numeroConta", "001234-5")
                .put("agenciaBancaria", "1234")
                .put("chavePix", "maria@gov.br")
                .put("cepResidencial", "20040-020")
                .put("dataNasc", "1990-05-12");
        JsonNode safeFacts = redactor.redactFacts(ctx, rawFacts);
        assertThat(safeFacts.toString())
                .contains("\"orgao\":7", "\"exceptionCode\":\"ERR_42\"")
                .doesNotContain("Maria", "12.345.678-9", "PARDA", "O+", "120.34567.89-0", "12034567890", "001234-5", "1234", "maria@gov.br", "20040-020", "1990-05-12");

        List<ResourceCommandMessage> diags = List.of(
                new ResourceCommandMessage(
                        ResourceCommandErrorCategory.VALIDATION,
                        "BULK_RULE_VIOLATION",
                        "CPF 12345678901 já cadastrado; CNPJ 12345678000199 duplicado; PIS 120.34567.89-0; CEP 20040-020; tel (21) 998765432; dtnasc=12/05/1990; valor '98765432100'",
                        null,
                        Map.of(
                                "orgao", 7,
                                "rejectedValue", "Maria Silva",
                                "nested", Map.of("nome", "Joao Souza", "status", "INVALID"),
                                "list", List.of("123.456.789-01", "safe-tag")
                        )
                ),
                new ResourceCommandMessage(
                        ResourceCommandErrorCategory.VALIDATION,
                        "BULK_TARGET_INVALID",
                        "nome: must not be blank; cpf: must not be blank",
                        null,
                        Map.of()
                )
        );
        List<ResourceCommandMessage> safeDiags = redactor.redactDiagnostics(ctx, diags);
        String serializedFirst = safeDiags.getFirst().toString();
        assertThat(serializedFirst).doesNotContain(
                "12345678901", "12345678000199", "120.34567.89-0", "20040-020", "998765432",
                "12/05/1990", "98765432100", "Maria Silva", "Joao Souza", "123.456.789-01"
        );
        assertThat(safeDiags.getFirst().metadata()).containsEntry("orgao", 7);
        assertThat(safeDiags.getFirst().metadata()).doesNotContainKey("rejectedValue");
        assertThat(safeDiags.getFirst().metadata().get("nested")).isEqualTo(Map.of("status", "INVALID"));
        assertThat(safeDiags.getFirst().metadata().get("list")).isEqualTo(List.of("[REDACTED]", "safe-tag"));
        // Standard Bean Validation messages without PII values remain intact
        assertThat(safeDiags.get(1).message()).isEqualTo("nome: must not be blank; cpf: must not be blank");
    }

    @Test
    void crossOperationConfirmationPreservesOriginalProposalPolicyAndAsyncQueuedPreservesPlans() {
        H2Fixture f = new H2Fixture("bulk_cross_op_and_async");
        Instant now = Instant.now();

        // 1. Alice creates a SINGLE_OWNER proposal on hr.people.bulk.update
        UUID updateProposalId = UUID.randomUUID();
        f.store.saveProposal(
                new StoredBulkProposal(
                        updateProposalId, "t1", "hr.people", "hr.people.bulk.update",
                        new CanonicalOperationRef("hr", "hr.people.bulk.update", "/api/people/bulk/update", "POST"),
                        BulkMode.UNIFORM_UPDATE, BulkExecutionMode.SYNC, ActionCollectionAtomicity.PER_ITEM,
                        BulkProposalStatus.READY, "alice", null, 1,
                        new BulkProposalTotals(1, 1, 1, 0),
                        mapper.createObjectNode().put("mode", "UNIFORM_UPDATE"),
                        null, List.of(), List.of(), now, now.plusSeconds(600), null, BulkApprovalPolicy.SINGLE_OWNER
                ),
                List.of(new StoredBulkProposalItem(
                        updateProposalId, 0, "42", WireIdType.INTEGER, "v1",
                        BulkProposalItemResult.Decision.EXECUTABLE,
                        mapper.createObjectNode().put("status", "ACTIVE"), null, List.of()))
        );

        // Alice sending her SINGLE_OWNER update proposal to FOUR_EYES bulk.create gets 404 (not spurious 403)
        BulkOperationContext aliceFourEyesCreate = createContext(
                "t1", "alice", ActionCollectionAtomicity.PER_ITEM, BulkApprovalPolicy.FOUR_EYES);
        assertThatThrownBy(() -> f.engine.confirm(
                aliceFourEyesCreate, new BulkConfirmationRequest(updateProposalId.toString()), "idem-cross-alice"))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> {
                    BulkExecutionException be = (BulkExecutionException) ex;
                    assertThat(be.status()).isEqualTo(HttpStatus.NOT_FOUND);
                    assertThat(be.errorCode()).isEqualTo("BULK_PROPOSAL_NOT_FOUND");
                });

        // Bob probing Alice's SINGLE_OWNER update proposal through FOUR_EYES bulk.create stays fail-closed (403)
        BulkOperationContext bobFourEyesCreate = createContext(
                "t1", "bob", ActionCollectionAtomicity.PER_ITEM, BulkApprovalPolicy.FOUR_EYES);
        assertThatThrownBy(() -> f.engine.confirm(
                bobFourEyesCreate, new BulkConfirmationRequest(updateProposalId.toString()), "idem-cross-bob"))
                .isInstanceOf(BulkExecutionException.class)
                .satisfies(ex -> assertThat(((BulkExecutionException) ex).status()).isEqualTo(HttpStatus.FORBIDDEN));

        // 2. Non-terminal ASYNC executor returning QUEUED must not have its proposal plans wiped prematurely
        org.praxisplatform.bulk.spi.BulkExecutor queuingAsyncExecutor = new org.praxisplatform.bulk.spi.BulkExecutor() {
            @Override
            public boolean supports(BulkExecutionMode executionMode) {
                return executionMode == BulkExecutionMode.ASYNC;
            }

            @Override
            public <ID, F> BulkExecution execute(
                    BulkOperationContext context,
                    BulkResourceBinding<ID, F> binding,
                    StoredBulkProposal proposal,
                    org.praxisplatform.bulk.model.StoredBulkExecution reservedExecution
            ) {
                return new BulkExecution(
                        reservedExecution.executionId().toString(),
                        reservedExecution.proposalId().toString(),
                        reservedExecution.operationRef(),
                        reservedExecution.mode(),
                        reservedExecution.executionMode(),
                        reservedExecution.atomicity(),
                        BulkExecutionStatus.QUEUED,
                        reservedExecution.createdAt(),
                        reservedExecution.updatedAt(),
                        null,
                        reservedExecution.totals(),
                        List.of()
                );
            }
        };
        DefaultBulkOperationEngine asyncEngine = new DefaultBulkOperationEngine(
                f.store,
                f.store,
                f.bindingResolver,
                f.tenantResolver,
                new BulkAuthorizationGuard() {},
                new DefaultBulkIntentRedactor(mapper),
                new DefaultBulkDiagnosticTranslator(),
                List.of(queuingAsyncExecutor),
                f.txManager,
                f.properties,
                mapper,
                null,
                BulkMetricsRecorder.NOOP
        );
        BulkProposal asyncProposal = asyncEngine.evaluateCreate(
                createContext("t1", "alice", ActionCollectionAtomicity.PER_ITEM, BulkApprovalPolicy.SINGLE_OWNER),
                new BulkCreateEvaluationRequest<>(BulkExecutionMode.ASYNC, List.of(BulkCreateItem.ofRow(0, Map.of("nome", "AsyncAna"))))
        );
        BulkExecution queuedExec = asyncEngine.confirm(
                createContext("t1", "alice", ActionCollectionAtomicity.PER_ITEM, BulkApprovalPolicy.SINGLE_OWNER),
                new BulkConfirmationRequest(asyncProposal.proposalId()),
                "idem-async-queued"
        );
        assertThat(queuedExec.status()).isEqualTo(BulkExecutionStatus.QUEUED);
        assertThat(f.store.findProposalItemsByDecision(
                UUID.fromString(asyncProposal.proposalId()), BulkProposalItemResult.Decision.EXECUTABLE, null, 10)
                .getFirst().plan()).isNotNull();
    }

    private static PraxisBulkProperties.OperationOverride overrideWithBytes(int bytes) {
        var o = new PraxisBulkProperties.OperationOverride();
        o.setMaxRequestBytes(bytes);
        return o;
    }

    private static BulkOperationContext createContext(
            String tenant,
            String actor,
            ActionCollectionAtomicity atomicity,
            BulkApprovalPolicy policy
    ) {
        return new BulkOperationContext(
                "hr.people",
                "hr.people.bulk.create",
                new CanonicalOperationRef("hr", "hr.people.bulk.create", "/api/people/bulk/create", "POST"),
                BulkMode.BULK_CREATE,
                atomicity,
                atomicity == ActionCollectionAtomicity.ATOMIC ? 50 : 200,
                tenant,
                actor,
                "corr-test",
                policy
        );
    }

    private final class H2Fixture {
        final DataSource dataSource;
        final JdbcTemplate jdbc;
        final JdbcBulkStore store;
        final RecordingTransactionManager txManager = new RecordingTransactionManager();
        final PraxisBulkProperties properties = new PraxisBulkProperties();
        final org.praxisplatform.bulk.spi.BulkResourceBindingResolver bindingResolver;
        final BulkTenantScopeResolver tenantResolver;
        final DefaultBulkOperationEngine engine;
        final int migrationsExecuted;
        final Map<Long, JsonNode> createdRecords = new LinkedHashMap<>();
        final AtomicLong sequence = new AtomicLong(1000L);
        final AtomicReference<String> currentTenant = new AtomicReference<>("t1");
        final AtomicReference<String> currentActor = new AtomicReference<>("alice");
        boolean leakPiiInFactsAndErrors = false;
        String failCreateOnName = null;

        H2Fixture(String dbName) {
            String url = "jdbc:h2:mem:" + dbName + "_" + UUID.randomUUID().toString().replace("-", "") + ";DB_CLOSE_DELAY=-1";
            this.dataSource = new DriverManagerDataSource(url, "sa", "");
            var result = Flyway.configure()
                    .dataSource(dataSource)
                    .locations("classpath:db/bulk/migration/h2")
                    .table("praxis_bulk_flyway_history")
                    .load()
                    .migrate();
            this.migrationsExecuted = result.migrationsExecuted;
            this.jdbc = new JdbcTemplate(dataSource);
            BulkSqlDialect dialect = BulkSqlDialect.resolve(BulkSqlDialect.Vendor.H2, url, "");
            this.store = new JdbcBulkStore(
                    new NamedParameterJdbcTemplate(dataSource),
                    new DataSourceTransactionManager(dataSource),
                    dialect,
                    mapper
            );
            BulkAuthorizationGuard guard = new BulkAuthorizationGuard() {};
            DefaultBulkIntentRedactor redactor = new DefaultBulkIntentRedactor(mapper);
            DefaultBulkDiagnosticTranslator translator = new DefaultBulkDiagnosticTranslator();

            BulkDomainResourceAdapter<Long, Object> dummyUpdateAdapter = new BulkDomainResourceAdapter<>() {
                @Override public Object readFilter(JsonNode filterNode) { return filterNode; }
                @Override public List<Long> selectBulkIdentities(Object filter, Collection<Long> included, Collection<Long> excluded, int limit) { return List.of(); }
                @Override public String currentVersion(Long id) { return "v1"; }
                @Override public Candidate evaluate(Long id, String expectedVersion, List<BulkFieldChange> changes, ResourceMutationContext ctx, BulkEditableFields editableFields) {
                    throw new UnsupportedOperationException();
                }
                @Override public void update(Long id, String expectedVersion, JsonNode plan, ResourceMutationContext ctx) {
                    throw new UnsupportedOperationException();
                }
            };

            BulkDomainCreateAdapter<Long> createAdapter = new BulkDomainCreateAdapter<>() {
                @Override
                public CreateCandidate evaluateCreate(int ordinal, String clientItemId, JsonNode payload, ResourceMutationContext ctx) {
                    String nome = payload.path("nome").asText("");
                    if (nome.isBlank()) {
                        if (leakPiiInFactsAndErrors) {
                            throw new ResponseStatusException(
                                    HttpStatus.UNPROCESSABLE_ENTITY,
                                    "Invalid row for cpf: 12345678901, email joao@gov.br, phone (11) 91234-5678, conta: 001234-5");
                        }
                        throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY, "nome: must not be blank");
                    }
                    JsonNode facts = leakPiiInFactsAndErrors
                            ? mapper.createObjectNode()
                                    .put("orgao", 7)
                                    .put("cpf", "123.456.789-01")
                                    .put("nome", "Ana Carolina")
                                    .put("email", "ana@gov.br")
                            : mapper.createObjectNode().put("orgao", 7);
                    return new CreateCandidate(payload.deepCopy(), facts);
                }

                @Override
                public Long create(JsonNode plan, ResourceMutationContext ctx) {
                    String nome = plan.path("nome").asText("");
                    if (failCreateOnName != null && failCreateOnName.equals(nome)) {
                        throw new DataIntegrityViolationException("duplicate key");
                    }
                    long id = sequence.getAndIncrement();
                    createdRecords.put(id, plan.deepCopy());
                    return id;
                }
            };

            @SuppressWarnings({"unchecked", "rawtypes"})
            BulkResourceBinding<Long, Object> binding = new BulkResourceBinding<>(
                    "hr.people",
                    dummyUpdateAdapter,
                    (BulkIdentityCodec) BulkIdentityCodecs.longs(),
                    null,
                    Map.of(),
                    Map.of(),
                    createAdapter
            );

            SpringSyncBulkExecutor executor = new SpringSyncBulkExecutor(
                    txManager, store, store, guard, translator, properties, true, BulkMessageResolver.defaults(), redactor);
            this.bindingResolver = key -> "hr.people".equals(key) ? Optional.of(binding) : Optional.empty();
            this.tenantResolver = new BulkTenantScopeResolver() {
                @Override public String currentTenantScope() { return currentTenant.get(); }
                @Override public String currentActor() { return currentActor.get(); }
            };
            this.engine = new DefaultBulkOperationEngine(
                    store,
                    store,
                    bindingResolver,
                    tenantResolver,
                    guard,
                    redactor,
                    translator,
                    List.of(executor),
                    txManager,
                    properties,
                    mapper,
                    null,
                    BulkMetricsRecorder.NOOP
            );
        }

        void setActor(String tenant, String actor) {
            currentTenant.set(tenant);
            currentActor.set(actor);
        }
    }

    private static final class RecordingTransactionManager extends AbstractPlatformTransactionManager {
        boolean lastReadOnly;
        boolean lastRollbackOnly;
        final AtomicInteger commits = new AtomicInteger();
        final AtomicInteger rollbacks = new AtomicInteger();

        @Override
        protected Object doGetTransaction() throws TransactionException {
            return new Object();
        }

        @Override
        protected void doBegin(Object transaction, TransactionDefinition definition) throws TransactionException {
            lastReadOnly = definition.isReadOnly();
            lastRollbackOnly = false;
        }

        @Override
        protected void doCommit(DefaultTransactionStatus status) throws TransactionException {
            lastRollbackOnly = status.isRollbackOnly();
            commits.incrementAndGet();
        }

        @Override
        protected void doRollback(DefaultTransactionStatus status) throws TransactionException {
            lastRollbackOnly = true;
            rollbacks.incrementAndGet();
        }
    }
}
