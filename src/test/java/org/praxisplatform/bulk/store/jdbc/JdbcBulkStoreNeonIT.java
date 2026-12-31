package org.praxisplatform.bulk.store.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.sql.Connection;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.praxisplatform.bulk.model.StoredBulkExecution;
import org.praxisplatform.bulk.model.StoredBulkExecutionItem;
import org.praxisplatform.bulk.model.StoredBulkProposal;
import org.praxisplatform.bulk.model.StoredBulkProposalItem;
import org.praxisplatform.bulk.model.WireIdType;
import org.praxisplatform.bulk.spi.BulkExecutionStore.ConfirmReservation;
import org.praxisplatform.bulk.spi.BulkExecutionStore.ConfirmReservation.ConcurrencyLimitExceeded;
import org.praxisplatform.bulk.spi.BulkExecutionStore.ConfirmReservation.IdempotencyKeyConflict;
import org.praxisplatform.bulk.spi.BulkExecutionStore.ConfirmReservation.IdempotentReplay;
import org.praxisplatform.bulk.spi.BulkExecutionStore.ConfirmReservation.ProposalAlreadyConsumed;
import org.praxisplatform.bulk.spi.BulkExecutionStore.ConfirmReservation.Reserved;
import org.praxisplatform.bulk.test.NeonTestDatabase;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.bulk.BulkApprovalPolicy;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkExecutionStatus;
import org.praxisplatform.uischema.bulk.BulkExecutionTotals;
import org.praxisplatform.uischema.bulk.BulkItemStatus;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposalItemResult;
import org.praxisplatform.uischema.bulk.BulkProposalStatus;
import org.praxisplatform.uischema.bulk.BulkProposalTotals;
import org.praxisplatform.uischema.dto.CursorPage;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

@Tag("neon")
class JdbcBulkStoreNeonIT {

    private NeonTestDatabase database;
    private ObjectMapper mapper;
    private JdbcBulkStore store;

    @BeforeEach
    void setUp() throws Exception {
        database = NeonTestDatabase.open();
        database.migrateBulk();
        mapper = JsonMapper.builder()
                .addModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .build();
        var dataSource = database.runtimeDataSource();
        try (Connection runtime = dataSource.getConnection()) {
            assertThat(runtime.getTransactionIsolation()).isEqualTo(Connection.TRANSACTION_READ_COMMITTED);
        }
        BulkSqlDialect dialect = BulkSqlDialect.detect(dataSource, database.bulkSchema());
        assertThat(dialect.vendor()).isEqualTo(BulkSqlDialect.Vendor.POSTGRESQL);
        assertThat(dialect.table("praxis_bulk_proposal"))
                .isEqualTo(database.bulkSchema() + ".praxis_bulk_proposal");
        store = new JdbcBulkStore(new NamedParameterJdbcTemplate(dataSource),
                new DataSourceTransactionManager(dataSource), dialect, mapper);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (database != null) {
            database.close();
        }
    }

    @Test
    void concurrentConfirmWithSameIdempotencyKeyProducesOneReservationAndSevenReplays() throws Exception {
        UUID proposalId = saveSampleProposal(Instant.now());
        List<ConfirmReservation> results = runConcurrent(8, idx -> store.reserveConfirmation(
                "tenant-a",
                "hr.items",
                "hr.items.bulk.update",
                proposalId,
                "same-key",
                "alice",
                "corr-" + idx,
                "pod-" + idx,
                Instant.now().plusSeconds(300),
                10,
                50,
                Instant.now()
        ));

        long reservedCount = results.stream().filter(Reserved.class::isInstance).count();
        long replayCount = results.stream().filter(IdempotentReplay.class::isInstance).count();
        assertThat(reservedCount).isEqualTo(1);
        assertThat(replayCount).isEqualTo(7);

        UUID winnerExecId = results.stream()
                .filter(Reserved.class::isInstance)
                .map(r -> ((Reserved) r).execution().executionId())
                .findFirst().orElseThrow();
        assertThat(results.stream()
                .filter(IdempotentReplay.class::isInstance)
                .map(r -> ((IdempotentReplay) r).existingExecution().executionId()))
                .containsOnly(winnerExecId);
    }

    @Test
    void concurrentConfirmWithDistinctKeysProducesOneReservationAndSevenConsumed() throws Exception {
        UUID proposalId = saveSampleProposal(Instant.now());
        List<ConfirmReservation> results = runConcurrent(8, idx -> store.reserveConfirmation(
                "tenant-a",
                "hr.items",
                "hr.items.bulk.update",
                proposalId,
                "distinct-key-" + idx,
                "alice",
                "corr-" + idx,
                "pod-" + idx,
                Instant.now().plusSeconds(300),
                10,
                50,
                Instant.now()
        ));

        assertThat(results.stream().filter(Reserved.class::isInstance)).hasSize(1);
        assertThat(results.stream().filter(ProposalAlreadyConsumed.class::isInstance)).hasSize(7);
    }

    @Test
    void reusedIdempotencyKeyAcrossDifferentProposalsConflictsWithoutBurningSecondProposal() {
        Instant now = Instant.now();
        UUID proposalA = saveSampleProposal(now);
        UUID proposalB = saveSampleProposal(now);

        ConfirmReservation first = store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", proposalA, "shared-key",
                "alice", null, "pod-1", now.plusSeconds(300), 10, 50, now);
        assertThat(first).isInstanceOf(Reserved.class);

        ConfirmReservation conflict = store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", proposalB, "shared-key",
                "alice", null, "pod-1", now.plusSeconds(300), 10, 50, now);
        assertThat(conflict).isInstanceOf(IdempotencyKeyConflict.class);
        assertThat(store.findProposal("tenant-a", "hr.items", proposalB).orElseThrow().consumedAt()).isNull();
    }

    @Test
    void concurrencyQuotaRejectionDoesNotConsumeProposal() {
        Instant now = Instant.now();
        UUID proposalA = saveSampleProposal(now);
        UUID proposalB = saveSampleProposal(now);

        ConfirmReservation active = store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", proposalA, "k-1",
                "alice", null, "pod-1", now.plusSeconds(300), 1, 10, now);
        assertThat(active).isInstanceOf(Reserved.class);

        ConfirmReservation rejected = store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", proposalB, "k-2",
                "alice", null, "pod-1", now.plusSeconds(300), 1, 10, now);
        assertThat(rejected).isInstanceOf(ConcurrencyLimitExceeded.class);
        assertThat(store.findProposal("tenant-a", "hr.items", proposalB).orElseThrow().consumedAt()).isNull();
    }

    @Test
    void incrementalReceiptsPreserveIntegerAndStringWireIdsAndExecutionSurvivesProposalPurge() {
        Instant t0 = Instant.parse("2026-10-01T10:00:00Z");
        UUID proposalId = saveSampleProposal(t0);
        Reserved reserved = (Reserved) store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", proposalId, "k-items",
                "alice", "corr-1", "pod-1", t0.plusSeconds(300), 10, 50, t0.plusSeconds(5));
        UUID executionId = reserved.execution().executionId();

        store.recordItemResult(executionId, new StoredBulkExecutionItem(
                executionId, 0, "42", WireIdType.INTEGER, BulkItemStatus.CONFIRMED,
                mapper.createObjectNode().put("orgao", 7), List.of(), t0.plusSeconds(6)));
        store.recordItemResult(executionId, new StoredBulkExecutionItem(
                executionId, 1, "EMP-099", WireIdType.STRING, BulkItemStatus.CONFIRMED,
                mapper.createObjectNode().put("orgao", 9), List.of(), t0.plusSeconds(7)));

        store.updateExecution(
                executionId,
                BulkExecutionStatus.COMPLETED,
                new BulkExecutionTotals(2, 0, 2, 0, 0, 0, 0, 0, 0),
                List.of(),
                null,
                null,
                t0.plusSeconds(8),
                t0.plusSeconds(8)
        );

        CursorPage<StoredBulkExecutionItem> page1 = store.findExecutionItems("tenant-a", "hr.items", executionId, 1, null);
        assertThat(page1.content()).hasSize(1);
        assertThat(page1.content().getFirst().wireIdentity()).isEqualTo(42);
        assertThat(page1.next()).isNotNull();

        Integer after = org.praxisplatform.bulk.engine.KeysetCursorCodec.decodeNullable(page1.next());
        CursorPage<StoredBulkExecutionItem> page2 = store.findExecutionItems("tenant-a", "hr.items", executionId, 1, after);
        assertThat(page2.content()).hasSize(1);
        assertThat(page2.content().getFirst().wireIdentity()).isEqualTo("EMP-099");
        assertThat(page2.next()).isNull();

        // Purge consumed proposal + proposal items while leaving execution and execution items intact.
        int purgedProposals = store.purgeExpiredProposals(t0.plusSeconds(1), t0.plusSeconds(10), 100);
        assertThat(purgedProposals).isEqualTo(1);
        assertThat(store.findProposal("tenant-a", "hr.items", proposalId)).isEmpty();

        StoredBulkExecution preserved = store.findExecution("tenant-a", "hr.items", executionId).orElseThrow();
        assertThat(preserved.status()).isEqualTo(BulkExecutionStatus.COMPLETED);
        assertThat(store.findExecutionItems("tenant-a", "hr.items", executionId, 10, null).content()).hasSize(2);

        int purgedExecutions = store.purgeTerminated(t0.plusSeconds(30), 100);
        assertThat(purgedExecutions).isEqualTo(1);
        assertThat(store.findExecution("tenant-a", "hr.items", executionId)).isEmpty();
    }

    @Test
    void reconcileExpiredLeasesTransitionsStaleWorkersToReconciliationRequired() {
        Instant t0 = Instant.parse("2026-10-01T12:00:00Z");
        UUID proposalId = saveSampleProposal(t0);
        Reserved reserved = (Reserved) store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", proposalId, "k-lease",
                "alice", null, "dead-pod", t0.plusSeconds(60), 10, 50, t0);
        UUID executionId = reserved.execution().executionId();

        int reconciled = store.reconcileExpiredLeases(t0.plusSeconds(120), t0.plusSeconds(120), 50);
        assertThat(reconciled).isEqualTo(1);

        StoredBulkExecution updated = store.findExecution("tenant-a", "hr.items", executionId).orElseThrow();
        assertThat(updated.status()).isEqualTo(BulkExecutionStatus.RECONCILIATION_REQUIRED);
        assertThat(updated.leaseExpiresAt()).isNull();
        BulkExecution publicExec = updated.toPublicExecution();
        assertThat(publicExec.status()).isEqualTo(BulkExecutionStatus.RECONCILIATION_REQUIRED);
        assertThat(publicExec.diagnostics()).extracting(d -> d.code()).containsExactly("BULK_LEASE_EXPIRED");
    }

    @Test
    void actorScopedIdempotencyLeaseRenewalAndUpdateGuardAfterExternalReconciliation() {
        Instant t0 = Instant.parse("2026-10-01T14:00:00Z");
        UUID propAlice = saveSampleProposalForActor(t0, "alice");
        UUID propBob = saveSampleProposalForActor(t0, "bob");

        // Same tenant/operation/Idempotency-Key across different actors does NOT collide
        Reserved aliceRes = (Reserved) store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", propAlice, "shared-op-key",
                "alice", null, "pod-1", t0.plusSeconds(60), 10, 50, t0);
        ConfirmReservation bobRes = store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", propBob, "shared-op-key",
                "bob", null, "pod-1", t0.plusSeconds(60), 10, 50, t0);
        assertThat(bobRes).isInstanceOf(Reserved.class);

        UUID execId = aliceRes.execution().executionId();
        assertThat(store.renewLease(execId, "pod-1", t0.plusSeconds(180), t0.plusSeconds(10))).isTrue();
        assertThat(store.renewLease(execId, "other-pod", t0.plusSeconds(240), t0.plusSeconds(20))).isFalse();

        // External reconciliation moves execution to RECONCILIATION_REQUIRED; later worker calls cannot renew or overwrite!
        assertThat(store.reconcileExpiredLeases(t0.plusSeconds(300), t0.plusSeconds(300), 10)).isEqualTo(2);
        assertThat(store.renewLease(execId, "pod-1", t0.plusSeconds(400), t0.plusSeconds(310))).isFalse();

        store.updateExecution(
                execId,
                BulkExecutionStatus.COMPLETED,
                new BulkExecutionTotals(2, 0, 2, 0, 0, 0, 0, 0, 0),
                List.of(),
                null,
                null,
                t0.plusSeconds(320),
                t0.plusSeconds(320)
        );
        StoredBulkExecution stillNeedsRecon = store.findExecution("tenant-a", "hr.items", execId).orElseThrow();
        assertThat(stillNeedsRecon.status()).isEqualTo(BulkExecutionStatus.RECONCILIATION_REQUIRED);
    }

    @Test
    void clockSkewItemTotalsReconciliationStaleReconcilePurgeAndNonRaceErrorPropagation() {
        Instant t0 = Instant.parse("2026-10-02T10:00:00Z");
        UUID propA = saveSampleProposal(t0);
        UUID propB = saveSampleProposal(t0);

        // 1. Non-race DataIntegrityViolationException (ownerInstanceId > 128 chars) must propagate instead of returning ProposalAlreadyConsumed
        assertThatThrownBy(() -> store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", propA, "non-race-key",
                "alice", null, "pod-".repeat(40), t0.plusSeconds(60), 10, 50, t0))
                .isInstanceOf(DataIntegrityViolationException.class);
        assertThat(store.findProposal("tenant-a", "hr.items", propA).orElseThrow().consumedAt()).isNull();

        // 2. Negative clock skew on markCancelRequested, renewLease, reconcileExpiredLeases, syncReconciliationTotals
        Reserved resA = (Reserved) store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", propA, "skew-a",
                "alice", null, "pod-1", t0.plusSeconds(30), 10, 50, t0);
        UUID execA = resA.execution().executionId();

        store.recordItemResult(execA, new StoredBulkExecutionItem(
                execA, 0, "42", WireIdType.INTEGER, BulkItemStatus.CONFIRMED, null, List.of(), t0.plusSeconds(1)));

        Instant skewedNow = t0.minusSeconds(15);
        assertThat(store.renewLease(execA, "pod-1", t0.plusSeconds(40), skewedNow)).isTrue();
        assertThat(store.markCancelRequested("tenant-a", "hr.items", execA, skewedNow)).isTrue();
        assertThat(store.findExecution("tenant-a", "hr.items", execA).orElseThrow().updatedAt()).isEqualTo(t0);

        // Reconcile expired lease with negative clock skew AND reconcile totals from recorded item rows (1 confirmed, 1 pending)
        int reconciled = store.reconcileExpiredLeases(t0.plusSeconds(60), skewedNow, 10);
        assertThat(reconciled).isEqualTo(1);
        StoredBulkExecution reconA = store.findExecution("tenant-a", "hr.items", execA).orElseThrow();
        assertThat(reconA.status()).isEqualTo(BulkExecutionStatus.RECONCILIATION_REQUIRED);
        assertThat(reconA.updatedAt()).isEqualTo(t0);
        assertThat(reconA.totals().confirmed()).isEqualTo(1);
        assertThat(reconA.totals().pending()).isEqualTo(1);

        // syncReconciliationTotals updates totals when in RECONCILIATION_REQUIRED and clamps updatedAt
        assertThat(store.syncReconciliationTotals(
                execA, new BulkExecutionTotals(2, 0, 1, 0, 0, 0, 0, 0, 1), skewedNow)).isTrue();
        StoredBulkExecution synced = store.findExecution("tenant-a", "hr.items", execA).orElseThrow();
        assertThat(synced.totals().unknown()).isEqualTo(1);

        // Second execution remains active so purgeStaleReconciliations only purges old RECONCILIATION_REQUIRED rows
        Reserved resB = (Reserved) store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", propB, "skew-b",
                "alice", null, "pod-2", t0.plusSeconds(300), 10, 50, t0);
        UUID execB = resB.execution().executionId();

        assertThat(store.purgeStaleReconciliations(t0.plusSeconds(5), 10)).isEqualTo(1);
        assertThat(store.findExecution("tenant-a", "hr.items", execA)).isEmpty();
        assertThat(store.findExecution("tenant-a", "hr.items", execB)).isPresent();
    }

    @Test
    void reconcileExpiredLeasesBatchesItemTotalsAcrossMultipleExecutions() {
        Instant t0 = Instant.parse("2026-10-03T10:00:00Z");
        UUID prop1 = saveSampleProposal(t0);
        UUID prop2 = saveSampleProposal(t0);
        UUID prop3 = saveSampleProposal(t0);

        Reserved exec1 = (Reserved) store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", prop1, "batch-1",
                "alice", null, "pod-1", t0.plusSeconds(30), 10, 50, t0);
        Reserved exec2 = (Reserved) store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", prop2, "batch-2",
                "alice", null, "pod-2", t0.plusSeconds(30), 10, 50, t0);
        Reserved activeExec3 = (Reserved) store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", prop3, "batch-3",
                "alice", null, "pod-3", t0.plusSeconds(300), 10, 50, t0);

        UUID id1 = exec1.execution().executionId();
        UUID id2 = exec2.execution().executionId();
        UUID id3 = activeExec3.execution().executionId();

        store.recordItemResult(id1, new StoredBulkExecutionItem(
                id1, 0, "42", WireIdType.INTEGER, BulkItemStatus.CONFIRMED, null, List.of(), t0.plusSeconds(1)));
        store.recordItemResult(id1, new StoredBulkExecutionItem(
                id1, 1, "EMP-099", WireIdType.STRING, BulkItemStatus.INVALID, null, List.of(), t0.plusSeconds(2)));

        int reconciled = store.reconcileExpiredLeases(t0.plusSeconds(120), t0.plusSeconds(120), 50);
        assertThat(reconciled).isEqualTo(2);

        StoredBulkExecution after1 = store.findExecution("tenant-a", "hr.items", id1).orElseThrow();
        assertThat(after1.status()).isEqualTo(BulkExecutionStatus.RECONCILIATION_REQUIRED);
        assertThat(after1.totals().confirmed()).isEqualTo(1);
        assertThat(after1.totals().invalid()).isEqualTo(1);
        assertThat(after1.totals().pending()).isZero();

        StoredBulkExecution after2 = store.findExecution("tenant-a", "hr.items", id2).orElseThrow();
        assertThat(after2.status()).isEqualTo(BulkExecutionStatus.RECONCILIATION_REQUIRED);
        assertThat(after2.totals().pending()).isEqualTo(2);

        StoredBulkExecution after3 = store.findExecution("tenant-a", "hr.items", id3).orElseThrow();
        assertThat(after3.status()).isEqualTo(BulkExecutionStatus.RUNNING);
    }

    @Test
    void bulkCreateFourEyesCreatedWireIdAndImmediatePlanPurgePersistOnPostgres17() {
        Instant t0 = Instant.parse("2026-10-01T15:00:00Z");
        UUID proposalId = UUID.randomUUID();
        store.saveProposal(
                new StoredBulkProposal(
                        proposalId,
                        "tenant-a",
                        "hr.people",
                        "hr.people.bulk.create",
                        new CanonicalOperationRef("hr", "hr.people.bulk.create", "/api/people/bulk/create", "POST"),
                        BulkMode.BULK_CREATE,
                        BulkExecutionMode.SYNC,
                        ActionCollectionAtomicity.PER_ITEM,
                        BulkProposalStatus.READY,
                        "alice",
                        "corr-create",
                        2,
                        new BulkProposalTotals(2, 2, 2, 0),
                        mapper.createObjectNode().put("mode", "BULK_CREATE").put("targetCount", 2),
                        mapper.createObjectNode().put("sharedSecret", "transient"),
                        List.of(),
                        List.of(),
                        t0,
                        t0.plusSeconds(86_400),
                        null,
                        BulkApprovalPolicy.FOUR_EYES
                ),
                List.of(
                        new StoredBulkProposalItem(
                                proposalId, 0, "row:0", WireIdType.STRING, null,
                                BulkProposalItemResult.Decision.EXECUTABLE,
                                mapper.createObjectNode().put("nome", "Maria"), null, List.of()),
                        new StoredBulkProposalItem(
                                proposalId, 1, "row:1", WireIdType.STRING, null,
                                BulkProposalItemResult.Decision.EXECUTABLE,
                                mapper.createObjectNode().put("nome", "Joao"), null, List.of())
                )
        );

        StoredBulkProposal loaded = store.findProposal("tenant-a", "hr.people", proposalId).orElseThrow();
        assertThat(loaded.mode()).isEqualTo(BulkMode.BULK_CREATE);
        assertThat(loaded.effectiveApprovalPolicy()).isEqualTo(BulkApprovalPolicy.FOUR_EYES);

        ConfirmReservation reserved = store.reserveConfirmation(
                "tenant-a", "hr.people", "hr.people.bulk.create", proposalId, "k-create-1",
                "bob", "corr-approve", "pod-1", t0.plusSeconds(300), 10, 50, t0.plusSeconds(10));
        assertThat(reserved).isInstanceOf(Reserved.class);
        StoredBulkExecution execution = ((Reserved) reserved).execution();
        assertThat(execution.mode()).isEqualTo(BulkMode.BULK_CREATE);
        assertThat(execution.actor()).isEqualTo("bob");
        assertThat(execution.proposalActor()).isEqualTo("alice");

        store.purgeProposalPlans(proposalId);
        StoredBulkProposal afterPurge = store.findProposal("tenant-a", "hr.people", proposalId).orElseThrow();
        assertThat(afterPurge.sharedPlan()).isNull();
        assertThat(store.findProposalItems("tenant-a", "hr.people", proposalId, 10, null).content())
                .allSatisfy(item -> assertThat(item.plan()).isNull());

        store.appendItemResults(execution.executionId(), List.of(
                new StoredBulkExecutionItem(
                        execution.executionId(), 0, "row:0", WireIdType.STRING,
                        BulkItemStatus.CONFIRMED, null, List.of(), t0.plusSeconds(11), "1001"),
                new StoredBulkExecutionItem(
                        execution.executionId(), 1, "row:1", WireIdType.STRING,
                        BulkItemStatus.CONFIRMED, null, List.of(), t0.plusSeconds(12), "1002")
        ));
        List<StoredBulkExecutionItem> results = store.findExecutionItems(
                "tenant-a", "hr.people", execution.executionId(), 10, null).content();
        assertThat(results).extracting(StoredBulkExecutionItem::targetWireId).containsExactly("row:0", "row:1");
        assertThat(results).extracting(StoredBulkExecutionItem::createdWireId).containsExactly("1001", "1002");
        assertThat(results).extracting(item -> item.toPublicItemResult().createdId()).containsExactly("1001", "1002");

        // Expired proposal immediately purges plan_json and shared_plan_json on confirmation attempt
        UUID expiredProposalId = UUID.randomUUID();
        store.saveProposal(
                new StoredBulkProposal(
                        expiredProposalId,
                        "tenant-a",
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
                        mapper.createObjectNode().put("shared", "sensitive"),
                        List.of(),
                        List.of(),
                        t0,
                        t0.plusSeconds(5),
                        null,
                        BulkApprovalPolicy.FOUR_EYES
                ),
                List.of(new StoredBulkProposalItem(
                        expiredProposalId, 0, "row:0", WireIdType.STRING, null,
                        BulkProposalItemResult.Decision.EXECUTABLE,
                        mapper.createObjectNode().put("cpf", "123.456.789-01"), null, List.of()))
        );
        ConfirmReservation expired = store.reserveConfirmation(
                "tenant-a", "hr.people", "hr.people.bulk.create", expiredProposalId, "k-expired",
                "bob", null, "pod-1", t0.plusSeconds(300), 10, 50, t0.plusSeconds(60));
        assertThat(expired).isInstanceOf(ConfirmReservation.ProposalExpired.class);
        assertThat(store.findProposal("tenant-a", "hr.people", expiredProposalId).orElseThrow().sharedPlan()).isNull();
        assertThat(store.findProposalItems("tenant-a", "hr.people", expiredProposalId, 10, null).content().getFirst().plan())
                .isNull();
    }

    private UUID saveSampleProposal(Instant now) {
        return saveSampleProposalForActor(now, "alice");
    }

    private UUID saveSampleProposalForActor(Instant now, String actor) {
        UUID proposalId = UUID.randomUUID();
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
                        2,
                        new BulkProposalTotals(2, 2, 2, 0),
                        mapper.createObjectNode().put("field", "status"),
                        mapper.createObjectNode().put("status", "ACTIVE"),
                        List.of(),
                        List.of(),
                        now,
                        now.plusSeconds(600),
                        null
                ),
                List.of(
                        new StoredBulkProposalItem(
                                proposalId, 0, "42", WireIdType.INTEGER, "v1",
                                BulkProposalItemResult.Decision.EXECUTABLE, mapper.createObjectNode(), null, List.of()),
                        new StoredBulkProposalItem(
                                proposalId, 1, "EMP-099", WireIdType.STRING, "v1",
                                BulkProposalItemResult.Decision.EXECUTABLE, mapper.createObjectNode(), null, List.of())
                )
        );
        return proposalId;
    }

    private <T> List<T> runConcurrent(int threads, java.util.function.IntFunction<T> task) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            CountDownLatch ready = new CountDownLatch(threads);
            CountDownLatch start = new CountDownLatch(1);
            List<Callable<T>> callables = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                final int idx = i;
                callables.add(() -> {
                    ready.countDown();
                    assertThat(start.await(10, TimeUnit.SECONDS))
                            .as("all workers received the same start signal").isTrue();
                    return task.apply(idx);
                });
            }
            List<Future<T>> futures = new ArrayList<>();
            for (Callable<T> callable : callables) {
                futures.add(pool.submit(callable));
            }
            assertThat(ready.await(10, TimeUnit.SECONDS))
                    .as("all workers reached the start barrier").isTrue();
            start.countDown();
            List<T> results = new ArrayList<>(threads);
            for (Future<T> future : futures) {
                results.add(future.get(60, TimeUnit.SECONDS));
            }
            return results;
        } finally {
            pool.shutdownNow();
            assertThat(pool.awaitTermination(60, TimeUnit.SECONDS))
                    .as("workers stopped before closing the runtime pool").isTrue();
        }
    }
}
