package org.praxisplatform.bulk.store.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.Statement;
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
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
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
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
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
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

@Tag("integration")
class JdbcBulkStorePostgresIT {

    private static final String BULK_SCHEMA = "praxis_bulk";
    private static final String TENANT_SCHEMA = "tenant_alpha";

    private HikariDataSource tenantRoutedDataSource;
    private ObjectMapper mapper;
    private JdbcBulkStore store;

    @BeforeEach
    void setUp() throws Exception {
        String url = readConfig("POSTGRES_TEST_URL");
        Assumptions.assumeTrue(url != null && !url.isBlank(), "POSTGRES_TEST_URL not configured");
        String user = readConfig("POSTGRES_TEST_USER", "praxis");
        String password = readConfig("POSTGRES_TEST_PASSWORD", "praxis");

        mapper = JsonMapper.builder()
                .addModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .build();

        HikariConfig adminCfg = new HikariConfig();
        adminCfg.setJdbcUrl(url);
        adminCfg.setUsername(user);
        adminCfg.setPassword(password);
        adminCfg.setMaximumPoolSize(4);
        try (HikariDataSource adminDs = new HikariDataSource(adminCfg)) {
            try (Connection conn = adminDs.getConnection();
                 Statement stmt = conn.createStatement()) {
                stmt.execute("DROP SCHEMA IF EXISTS " + BULK_SCHEMA + " CASCADE");
                stmt.execute("CREATE SCHEMA " + BULK_SCHEMA);
                stmt.execute("CREATE SCHEMA IF NOT EXISTS " + TENANT_SCHEMA);
            }

            Flyway.configure()
                    .dataSource(adminDs)
                    .schemas(BULK_SCHEMA)
                    .defaultSchema(BULK_SCHEMA)
                    .createSchemas(false)
                    .locations("classpath:db/bulk/migration/postgresql")
                    .load()
                    .migrate();
        }

        // Simulate TenantSchemaRoutingDataSource switching PostgreSQL search_path away from praxis_bulk.
        HikariConfig tenantCfg = new HikariConfig();
        tenantCfg.setJdbcUrl(url);
        tenantCfg.setUsername(user);
        tenantCfg.setPassword(password);
        tenantCfg.setMaximumPoolSize(10);
        tenantCfg.setConnectionInitSql("SET search_path TO " + TENANT_SCHEMA);
        tenantRoutedDataSource = new HikariDataSource(tenantCfg);

        BulkSqlDialect dialect = BulkSqlDialect.detect(tenantRoutedDataSource, BULK_SCHEMA);
        assertThat(dialect.vendor()).isEqualTo(BulkSqlDialect.Vendor.POSTGRESQL);

        store = new JdbcBulkStore(
                new NamedParameterJdbcTemplate(tenantRoutedDataSource),
                new DataSourceTransactionManager(tenantRoutedDataSource),
                dialect,
                mapper
        );
    }

    @AfterEach
    void tearDown() {
        if (tenantRoutedDataSource != null) {
            tenantRoutedDataSource.close();
        }
    }

    @Test
    void schemaQualifiedConcurrencyQuotasReceiptsAndLeaseReconciliationWorkOnPostgres17() throws Exception {
        Instant t0 = Instant.parse("2026-10-01T10:00:00Z");

        // 1. Concurrent same Idempotency-Key race under PostgreSQL READ COMMITTED.
        UUID sameKeyProposal = saveProposal(t0);
        List<ConfirmReservation> sameKeyResults = runConcurrent(8, idx -> store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", sameKeyProposal, "pg-same-key",
                "alice", "corr-" + idx, "pod-" + idx, t0.plusSeconds(300), 10, 50, t0.plusSeconds(1)));
        assertThat(sameKeyResults.stream().filter(Reserved.class::isInstance)).hasSize(1);
        assertThat(sameKeyResults.stream().filter(IdempotentReplay.class::isInstance)).hasSize(7);

        // 2. Concurrent distinct Idempotency-Key race on one proposal.
        UUID distinctProposal = saveProposal(t0);
        List<ConfirmReservation> distinctResults = runConcurrent(8, idx -> store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", distinctProposal, "pg-distinct-" + idx,
                "alice", "corr-" + idx, "pod-" + idx, t0.plusSeconds(300), 10, 50, t0.plusSeconds(1)));
        assertThat(distinctResults.stream().filter(Reserved.class::isInstance)).hasSize(1);
        assertThat(distinctResults.stream().filter(ProposalAlreadyConsumed.class::isInstance)).hasSize(7);

        // 3. Reused idempotency key across distinct proposals triggers DataIntegrityViolationException recovery.
        UUID conflictProposal = saveProposal(t0);
        ConfirmReservation conflict = store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", conflictProposal, "pg-same-key",
                "alice", "corr-conflict", "pod-1", t0.plusSeconds(300), 10, 50, t0.plusSeconds(2));
        assertThat(conflict).isInstanceOf(IdempotencyKeyConflict.class);
        assertThat(store.findProposal("tenant-a", "hr.items", conflictProposal).orElseThrow().consumedAt()).isNull();

        // 3b. Different actor in same tenant CAN reuse the same Idempotency-Key independently.
        UUID bobProposal = saveProposal(t0, "bob");
        ConfirmReservation bobReserved = store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", bobProposal, "pg-same-key",
                "bob", "corr-bob", "pod-bob", t0.plusSeconds(300), 10, 50, t0.plusSeconds(2));
        assertThat(bobReserved).isInstanceOf(Reserved.class);

        // 4. Quota limit rejects without burning proposal.
        ConfirmReservation quotaReject = store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", conflictProposal, "pg-quota",
                "alice", "corr-quota", "pod-1", t0.plusSeconds(300), 2, 50, t0.plusSeconds(3));
        assertThat(quotaReject).isInstanceOf(ConcurrencyLimitExceeded.class);
        assertThat(store.findProposal("tenant-a", "hr.items", conflictProposal).orElseThrow().consumedAt()).isNull();

        // 5. Incremental receipts, keyset pagination, lease renewal, proposal cascade purge, and lease reconciliation.
        UUID winnerExecId = ((Reserved) sameKeyResults.stream()
                .filter(Reserved.class::isInstance).findFirst().orElseThrow()).execution().executionId();
        UUID bobExecId = ((Reserved) bobReserved).execution().executionId();
        assertThat(store.renewLease(bobExecId, "pod-bob", t0.plusSeconds(360), t0.plusSeconds(4))).isTrue();
        store.recordItemResult(winnerExecId, new StoredBulkExecutionItem(
                winnerExecId, 0, "101", WireIdType.INTEGER, BulkItemStatus.CONFIRMED,
                mapper.createObjectNode().put("orgao", 4), List.of(), t0.plusSeconds(4)));
        store.recordItemResult(winnerExecId, new StoredBulkExecutionItem(
                winnerExecId, 1, "DOC-202", WireIdType.STRING, BulkItemStatus.INVALID,
                mapper.createObjectNode().put("orgao", 5), List.of(), t0.plusSeconds(5)));

        CursorPage<StoredBulkExecutionItem> p1 = store.findExecutionItems("tenant-a", "hr.items", winnerExecId, 1, null);
        assertThat(p1.content()).singleElement().satisfies(i -> assertThat(i.wireIdentity()).isEqualTo(101));
        assertThat(p1.next()).isNotNull();

        store.updateExecution(
                winnerExecId,
                BulkExecutionStatus.COMPLETED_WITH_ERRORS,
                new BulkExecutionTotals(2, 0, 1, 0, 0, 1, 0, 0, 0),
                List.of(),
                null,
                null,
                t0.plusSeconds(6),
                t0.plusSeconds(6)
        );

        int purgedProposals = store.purgeExpiredProposals(t0.plusSeconds(1), t0.plusSeconds(10), 100);
        assertThat(purgedProposals).isGreaterThanOrEqualTo(3);
        assertThat(store.findExecution("tenant-a", "hr.items", winnerExecId)).isPresent();
        assertThat(store.findExecutionItems("tenant-a", "hr.items", winnerExecId, 10, null).content()).hasSize(2);

        int reconciled = store.reconcileExpiredLeases(t0.plusSeconds(400), t0.plusSeconds(400), 50);
        assertThat(reconciled).isEqualTo(2);
        UUID distinctExecId = ((Reserved) distinctResults.stream()
                .filter(Reserved.class::isInstance).findFirst().orElseThrow()).execution().executionId();
        StoredBulkExecution leasedOut = store.findExecution("tenant-a", "hr.items", distinctExecId).orElseThrow();
        assertThat(leasedOut.status()).isEqualTo(BulkExecutionStatus.RECONCILIATION_REQUIRED);
        // Guard prevents late worker from overwriting RECONCILIATION_REQUIRED
        assertThat(store.renewLease(bobExecId, "pod-bob", t0.plusSeconds(500), t0.plusSeconds(410))).isFalse();
        assertThat(store.updateExecution(
                bobExecId,
                BulkExecutionStatus.COMPLETED,
                new BulkExecutionTotals(2, 0, 2, 0, 0, 0, 0, 0, 0),
                List.of(),
                null,
                null,
                t0.plusSeconds(420),
                t0.plusSeconds(420)
        )).isFalse();
        assertThat(store.findExecution("tenant-a", "hr.items", bobExecId).orElseThrow().status())
                .isEqualTo(BulkExecutionStatus.RECONCILIATION_REQUIRED);

        // 6. Negative clock skew clamping, item-aware lease reconciliation, syncReconciliationTotals, and stale reconciliation purge
        UUID skewProp = saveProposal(t0.plusSeconds(10));
        Instant skewBase = t0.plusSeconds(10);
        Reserved skewRes = (Reserved) store.reserveConfirmation(
                "tenant-a", "hr.items", "hr.items.bulk.update", skewProp, "pg-skew-key",
                "alice", "corr-skew", "pod-skew", skewBase.plusSeconds(30), 10, 50, skewBase);
        UUID skewExecId = skewRes.execution().executionId();
        store.recordItemResult(skewExecId, new StoredBulkExecutionItem(
                skewExecId, 0, "101", WireIdType.INTEGER, BulkItemStatus.CONFIRMED, null, List.of(), skewBase.plusSeconds(1)));

        Instant earlier = skewBase.minusSeconds(20);
        assertThat(store.renewLease(skewExecId, "pod-skew", skewBase.plusSeconds(40), earlier)).isTrue();
        assertThat(store.markCancelRequested("tenant-a", "hr.items", skewExecId, earlier)).isTrue();
        assertThat(store.reconcileExpiredLeases(skewBase.plusSeconds(120), earlier, 10)).isEqualTo(1);

        StoredBulkExecution reconSkew = store.findExecution("tenant-a", "hr.items", skewExecId).orElseThrow();
        assertThat(reconSkew.status()).isEqualTo(BulkExecutionStatus.RECONCILIATION_REQUIRED);
        assertThat(reconSkew.updatedAt()).isEqualTo(skewBase);
        assertThat(reconSkew.totals().confirmed()).isEqualTo(1);
        assertThat(reconSkew.totals().pending()).isEqualTo(1);

        assertThat(store.syncReconciliationTotals(
                skewExecId, new BulkExecutionTotals(2, 0, 1, 0, 0, 0, 0, 0, 1), earlier)).isTrue();
        assertThat(store.findExecution("tenant-a", "hr.items", skewExecId).orElseThrow().totals().unknown())
                .isEqualTo(1);
        assertThat(store.purgeStaleReconciliations(skewBase.plusSeconds(500), 10)).isEqualTo(3);
    }

    private UUID saveProposal(Instant now) {
        return saveProposal(now, "alice");
    }

    private UUID saveProposal(Instant now, String actor) {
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
                                proposalId, 0, "101", WireIdType.INTEGER, "v1",
                                BulkProposalItemResult.Decision.EXECUTABLE, mapper.createObjectNode(), null, List.of()),
                        new StoredBulkProposalItem(
                                proposalId, 1, "DOC-202", WireIdType.STRING, "v1",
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
                    start.await(5, TimeUnit.SECONDS);
                    return task.apply(idx);
                });
            }
            List<Future<T>> futures = new ArrayList<>();
            for (Callable<T> callable : callables) {
                futures.add(pool.submit(callable));
            }
            ready.await(5, TimeUnit.SECONDS);
            start.countDown();
            List<T> results = new ArrayList<>(threads);
            for (Future<T> future : futures) {
                results.add(future.get(15, TimeUnit.SECONDS));
            }
            return results;
        } finally {
            pool.shutdownNow();
        }
    }

    private static String readConfig(String key) {
        return readConfig(key, null);
    }

    private static String readConfig(String key, String fallback) {
        String env = System.getenv(key);
        if (env != null && !env.isBlank()) {
            return env.trim();
        }
        String prop = System.getProperty(key);
        if (prop != null && !prop.isBlank()) {
            return prop.trim();
        }
        return fallback;
    }
}
