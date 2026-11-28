package org.praxisplatform.bulk.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import jakarta.validation.constraints.NotBlank;
import java.sql.Connection;
import java.sql.Statement;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.bulk.autoconfig.PraxisBulkProperties;
import org.praxisplatform.bulk.spi.BulkAtomicCommandHandler;
import org.praxisplatform.bulk.spi.BulkAuthorizationGuard;
import org.praxisplatform.bulk.spi.BulkResourceBinding;
import org.praxisplatform.bulk.spi.BulkTenantScopeResolver;
import org.praxisplatform.bulk.store.jdbc.BulkSqlDialect;
import org.praxisplatform.bulk.store.jdbc.JdbcBulkStore;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.annotation.BulkEditable;
import org.praxisplatform.uischema.bulk.BulkCommandEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkConfirmationRequest;
import org.praxisplatform.uischema.bulk.BulkDomainCommandAdapter;
import org.praxisplatform.uischema.bulk.BulkDomainResourceAdapter;
import org.praxisplatform.uischema.bulk.BulkEditableFields;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkExecutionStatus;
import org.praxisplatform.uischema.bulk.BulkFieldChange;
import org.praxisplatform.uischema.bulk.BulkIdentityCodec;
import org.praxisplatform.uischema.bulk.BulkIdentityCodecs;
import org.praxisplatform.uischema.bulk.BulkItemChange;
import org.praxisplatform.uischema.bulk.BulkItemEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkItemStatus;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposal;
import org.praxisplatform.uischema.bulk.BulkProposalStatus;
import org.praxisplatform.uischema.bulk.BulkSelection;
import org.praxisplatform.uischema.bulk.BulkSelectionMode;
import org.praxisplatform.uischema.bulk.BulkTarget;
import org.praxisplatform.uischema.bulk.BulkUniformEvaluationRequest;
import org.praxisplatform.uischema.concurrency.ResourceVersionPreconditionException;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;
import org.praxisplatform.uischema.service.base.ResourceMutationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.orm.jpa.JpaTransactionManager;
import org.springframework.orm.jpa.LocalContainerEntityManagerFactoryBean;
import org.springframework.orm.jpa.SharedEntityManagerCreator;
import org.springframework.orm.jpa.vendor.HibernateJpaVendorAdapter;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.support.TransactionTemplate;

@Tag("unit")
class BulkJpaPersistenceTest {

    @Entity
    @Table(name = "bulk_jpa_item")
    public static class BulkTestItemEntity {

        @Id
        private Long id;

        @Version
        private Long version;

        @Column(name = "code", nullable = false, unique = true, length = 64)
        private String code;

        @NotBlank
        @Column(name = "status", nullable = false, length = 64)
        private String status;

        protected BulkTestItemEntity() {}

        BulkTestItemEntity(Long id, String code, String status) {
            this.id = id;
            this.code = code;
            this.status = status;
        }

        public Long getId() { return id; }
        public Long getVersion() { return version; }
        public String getCode() { return code; }
        public void setCode(String code) { this.code = code; }
        public String getStatus() { return status; }
        public void setStatus(String status) { this.status = status; }
    }

    static class UpdateDto {
        @BulkEditable
        public String code;
        @BulkEditable
        public String status;
    }

    private ObjectMapper mapper;
    private JdbcDataSource dataSource;
    private JdbcTemplate jdbcTemplate;
    private LocalContainerEntityManagerFactoryBean emfBean;
    private EntityManagerFactory emf;
    private JpaTransactionManager jpaTxManager;
    private DefaultBulkOperationEngine engine;
    private final AtomicBoolean bumpVersionConcurrentlyOnItem1 = new AtomicBoolean(false);
    private final AtomicBoolean failAtomicHandlerAfterMutation = new AtomicBoolean(false);

    @BeforeEach
    void setUp() throws Exception {
        mapper = JsonMapper.builder()
                .addModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .build();

        String dbName = "bulk_jpa_" + UUID.randomUUID().toString().replace("-", "");
        dataSource = new JdbcDataSource();
        dataSource.setURL("jdbc:h2:mem:" + dbName + ";DB_CLOSE_DELAY=-1;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE");
        dataSource.setUser("sa");
        dataSource.setPassword("");

        try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE SCHEMA IF NOT EXISTS praxis_bulk");
            stmt.execute("SET SCHEMA PUBLIC");
        }

        Flyway.configure()
                .dataSource(dataSource)
                .schemas("praxis_bulk")
                .defaultSchema("praxis_bulk")
                .createSchemas(false)
                .locations("classpath:db/bulk/migration/h2")
                .load()
                .migrate();

        jdbcTemplate = new JdbcTemplate(dataSource);
        jdbcTemplate.execute("SET SCHEMA PUBLIC");

        emfBean = new LocalContainerEntityManagerFactoryBean();
        emfBean.setDataSource(dataSource);
        emfBean.setPackagesToScan(BulkJpaPersistenceTest.class.getPackageName());
        HibernateJpaVendorAdapter vendor = new HibernateJpaVendorAdapter();
        vendor.setShowSql(false);
        vendor.setGenerateDdl(true);
        emfBean.setJpaVendorAdapter(vendor);
        Properties jpaProps = new Properties();
        jpaProps.put("hibernate.hbm2ddl.auto", "create-drop");
        jpaProps.put("hibernate.dialect", "org.hibernate.dialect.H2Dialect");
        jpaProps.put("jakarta.persistence.validation.mode", "callback");
        emfBean.setJpaProperties(jpaProps);
        emfBean.afterPropertiesSet();
        emf = emfBean.getObject();

        jpaTxManager = new JpaTransactionManager(emf);
        EntityManager sharedEm = SharedEntityManagerCreator.createSharedEntityManager(emf);

        TransactionTemplate setupTx = new TransactionTemplate(jpaTxManager);
        setupTx.executeWithoutResult(s -> {
            sharedEm.persist(new BulkTestItemEntity(1L, "CODE-1", "DRAFT"));
            sharedEm.persist(new BulkTestItemEntity(2L, "CODE-2", "DRAFT"));
            sharedEm.persist(new BulkTestItemEntity(3L, "CODE-3", "DRAFT"));
        });

        ObjectNode schema = (ObjectNode) mapper.readTree("""
                {
                  "type": "object",
                  "properties": {
                    "code": { "type": "string" },
                    "status": { "type": "string" }
                  }
                }
                """);
        BulkEditableFields editableFields = BulkEditableFields.compile(
                mapper, mapper.constructType(UpdateDto.class), schema, io.swagger.v3.oas.models.SpecVersion.V31, Set.of());

        BulkDomainResourceAdapter<Long, Map<String, Object>> adapter = new BulkDomainResourceAdapter<>() {
            @Override
            public Map<String, Object> readFilter(JsonNode normalizedFilter) {
                return Map.of();
            }

            @Override
            public List<Long> selectBulkIdentities(
                    Map<String, Object> filter, Collection<Long> included, Collection<Long> excluded, int maxTargets) {
                Set<Long> exSet = excluded == null ? Set.of() : Set.copyOf(excluded);
                List<Long> source = included != null ? List.copyOf(included) : List.of(1L, 2L, 3L);
                return source.stream().filter(id -> !exSet.contains(id)).limit(maxTargets).toList();
            }

            @Override
            public String currentVersion(Long id) {
                BulkTestItemEntity entity = sharedEm.find(BulkTestItemEntity.class, id);
                return entity == null ? null : Long.toString(entity.getVersion());
            }

            @Override
            public Candidate evaluate(
                    Long id,
                    String expectedVersion,
                    List<BulkFieldChange> changes,
                    ResourceMutationContext context,
                    BulkEditableFields fields) {
                BulkTestItemEntity entity = sharedEm.find(BulkTestItemEntity.class, id);
                if (entity == null || !Long.toString(entity.getVersion()).equals(expectedVersion)) {
                    throw ResourceVersionPreconditionException.stale();
                }
                ObjectNode plan = mapper.createObjectNode();
                for (BulkFieldChange change : changes) {
                    if ("code".equals(change.field()) && change.value() != null) {
                        entity.setCode(change.value().asText());
                        plan.put("code", change.value().asText());
                    } else if ("status".equals(change.field()) && change.value() != null) {
                        entity.setStatus(change.value().asText());
                        plan.put("status", change.value().asText());
                    }
                }
                return new Candidate(
                        Long.toString(entity.getVersion()),
                        mapper.createObjectNode().put("id", id),
                        plan);
            }

            @Override
            public void update(
                    Long id,
                    String expectedVersion,
                    JsonNode candidate,
                    ResourceMutationContext context) {
                BulkTestItemEntity entity = sharedEm.find(BulkTestItemEntity.class, id);
                if (entity == null || !Long.toString(entity.getVersion()).equals(expectedVersion)) {
                    throw ResourceVersionPreconditionException.stale();
                }
                if (candidate.has("code")) {
                    entity.setCode(candidate.get("code").asText());
                }
                if (candidate.has("status")) {
                    entity.setStatus(candidate.get("status").asText());
                }
                if (id == 1L && bumpVersionConcurrentlyOnItem1.compareAndSet(true, false)) {
                    jdbcTemplate.update("UPDATE public.bulk_jpa_item SET version = version + 1 WHERE id = 1");
                }
            }

            @Override
            public void discardEvaluationState() {
                sharedEm.clear();
            }
        };

        BulkSqlDialect dialect = BulkSqlDialect.detect(dataSource, "praxis_bulk");
        JdbcBulkStore jdbcStore = new JdbcBulkStore(
                new NamedParameterJdbcTemplate(dataSource),
                new DataSourceTransactionManager(dataSource),
                dialect,
                mapper);

        PraxisBulkProperties props = new PraxisBulkProperties();
        DefaultBulkDiagnosticTranslator translator = new DefaultBulkDiagnosticTranslator();
        SpringSyncBulkExecutor executor = new SpringSyncBulkExecutor(
                jpaTxManager, jdbcStore, jdbcStore, new BulkAuthorizationGuard() {}, translator, props);
        BulkDomainCommandAdapter<Long> atomicApproveEval = new BulkDomainCommandAdapter<>() {
            @Override
            public BulkDomainResourceAdapter.Candidate evaluate(Long id, String expectedVersion, JsonNode parameters) {
                BulkTestItemEntity entity = sharedEm.find(BulkTestItemEntity.class, id);
                if (entity == null || !Long.toString(entity.getVersion()).equals(expectedVersion)) {
                    throw ResourceVersionPreconditionException.stale();
                }
                return new BulkDomainResourceAdapter.Candidate(
                        Long.toString(entity.getVersion()),
                        mapper.createObjectNode().put("id", id),
                        parameters);
            }

            @Override
            public void execute(Long id, String expectedVersion, JsonNode evaluatedPlan) {
                throw new AssertionError("ATOMIC handler must be invoked");
            }
        };
        BulkAtomicCommandHandler<Long> atomicApproveHandler = (ctx, targets) -> {
            for (var t : targets) {
                BulkTestItemEntity entity = sharedEm.find(BulkTestItemEntity.class, t.domainId());
                if (entity == null || !Long.toString(entity.getVersion()).equals(t.observedVersion())) {
                    throw ResourceVersionPreconditionException.stale();
                }
                entity.setStatus(t.plan().path("targetStatus").asText("APPROVED"));
            }
            if (failAtomicHandlerAfterMutation.compareAndSet(true, false)) {
                sharedEm.flush();
                throw new IllegalStateException("Business invariant failed across batch");
            }
            return Map.of();
        };
        @SuppressWarnings({"unchecked", "rawtypes"})
        BulkResourceBinding<Long, Map<String, Object>> binding = new BulkResourceBinding<>(
                "hr.items",
                adapter,
                (BulkIdentityCodec) BulkIdentityCodecs.longs(),
                editableFields,
                Map.of("hr.items.jpa-approve-atomic", atomicApproveEval),
                Map.of("hr.items.jpa-approve-atomic", atomicApproveHandler));
        engine = new DefaultBulkOperationEngine(
                jdbcStore,
                jdbcStore,
                key -> "hr.items".equals(key) ? Optional.of(binding) : Optional.empty(),
                new BulkTenantScopeResolver() {
                    @Override public String currentTenantScope() { return "default"; }
                    @Override public String currentActor() { return "alice"; }
                },
                new BulkAuthorizationGuard() {},
                new DefaultBulkIntentRedactor(mapper),
                translator,
                List.of(executor),
                jpaTxManager,
                props,
                mapper,
                null,
                BulkMetricsRecorder.NOOP);
    }

    @AfterEach
    void tearDown() {
        if (emfBean != null) {
            emfBean.destroy();
        }
    }

    @Test
    void dryRunRollbackLeavesEntitiesUntouchedAndPerItemCommitBumpsHibernateVersion() {
        BulkOperationContext perItemCtx = context(BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM);

        BulkProposal proposal = engine.evaluateUniform(
                perItemCtx,
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(
                                BulkSelectionMode.EXPLICIT,
                                List.of(new BulkTarget<>("1", "0")),
                                null,
                                null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("APPROVED")))));

        assertThat(proposal.status()).isEqualTo(BulkProposalStatus.READY);
        assertThat(statusInDb(1L)).isEqualTo("DRAFT");
        assertThat(versionInDb(1L)).isEqualTo(0L);

        BulkExecution exec = engine.confirm(perItemCtx, new BulkConfirmationRequest(proposal.proposalId()), "jpa-ok");
        assertThat(exec.status()).isEqualTo(BulkExecutionStatus.COMPLETED);
        assertThat(exec.totals().confirmed()).isEqualTo(1);
        assertThat(exec.totals().unchanged()).isZero();
        assertThat(statusInDb(1L)).isEqualTo("APPROVED");
        assertThat(versionInDb(1L)).isEqualTo(1L);
    }

    @Test
    void perItemUniqueConstraintAndBeanValidationAtCommitAreTranslatedAndSanitized() {
        BulkOperationContext perItemCtx = context(BulkMode.PER_ITEM_UPDATE, ActionCollectionAtomicity.PER_ITEM);

        BulkProposal proposal = engine.evaluateItems(
                perItemCtx,
                new BulkItemEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        List.of(
                                new BulkItemChange<>("1", "0",
                                        List.of(BulkFieldChange.set("code", mapper.getNodeFactory().textNode("CODE-2")))),
                                new BulkItemChange<>("2", "0",
                                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("   ")))),
                                new BulkItemChange<>("3", "0",
                                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("ACTIVE")))))));

        BulkExecution exec = engine.confirm(perItemCtx, new BulkConfirmationRequest(proposal.proposalId()), "jpa-mixed");
        assertThat(exec.status()).isEqualTo(BulkExecutionStatus.COMPLETED_WITH_ERRORS);
        assertThat(exec.totals().conflict()).isEqualTo(1);
        assertThat(exec.totals().invalid()).isEqualTo(1);
        assertThat(exec.totals().confirmed()).isEqualTo(1);

        var results = engine.getExecutionResults("hr.items", UUID.fromString(exec.executionId()), 10, null);
        assertThat(results.content().get(0).status()).isEqualTo(BulkItemStatus.CONFLICT);
        assertThat(results.content().get(0).diagnostics().getFirst().code()).isEqualTo("BULK_DATA_INTEGRITY_CONFLICT");

        assertThat(results.content().get(1).status()).isEqualTo(BulkItemStatus.INVALID);
        assertThat(results.content().get(1).diagnostics().getFirst().code()).isEqualTo("BULK_TARGET_INVALID");
        assertThat(results.content().get(1).diagnostics().getFirst().message())
                .doesNotContain("BulkTestItemEntity")
                .contains("status");

        assertThat(results.content().get(2).status()).isEqualTo(BulkItemStatus.CONFIRMED);
        assertThat(statusInDb(3L)).isEqualTo("ACTIVE");
    }

    @Test
    void atomicUniqueConstraintRollbackAtFlushRevertsPriorEntityMutationAndReportsExecutionDiagnostic() {
        BulkOperationContext atomicCtx = context(BulkMode.PER_ITEM_UPDATE, ActionCollectionAtomicity.ATOMIC);

        BulkProposal proposal = engine.evaluateItems(
                atomicCtx,
                new BulkItemEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        List.of(
                                new BulkItemChange<>("1", "0",
                                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("APPROVED")))),
                                new BulkItemChange<>("2", "0",
                                        List.of(BulkFieldChange.set("code", mapper.getNodeFactory().textNode("CODE-3")))))));

        BulkExecution exec = engine.confirm(atomicCtx, new BulkConfirmationRequest(proposal.proposalId()), "jpa-atomic-fail");
        assertThat(exec.status()).isEqualTo(BulkExecutionStatus.COMPLETED_WITH_ERRORS);
        assertThat(exec.totals().confirmed()).isZero();
        assertThat(exec.totals().notProcessed()).isEqualTo(2);
        assertThat(exec.diagnostics()).extracting(d -> d.code()).containsExactly("BULK_DATA_INTEGRITY_CONFLICT");

        assertThat(statusInDb(1L)).isEqualTo("DRAFT");
        assertThat(versionInDb(1L)).isEqualTo(0L);
        assertThat(codeInDb(2L)).isEqualTo("CODE-2");
    }

    @Test
    void hibernateStaleObjectStateAtCommitMapsToVersionConflict() {
        BulkOperationContext perItemCtx = context(BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM);

        BulkProposal proposal = engine.evaluateUniform(
                perItemCtx,
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(
                                BulkSelectionMode.EXPLICIT,
                                List.of(new BulkTarget<>("1", "0")),
                                null,
                                null),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("APPROVED")))));

        bumpVersionConcurrentlyOnItem1.set(true);
        BulkExecution exec = engine.confirm(perItemCtx, new BulkConfirmationRequest(proposal.proposalId()), "jpa-stale");
        assertThat(exec.status()).isEqualTo(BulkExecutionStatus.COMPLETED_WITH_ERRORS);
        assertThat(exec.totals().conflict()).isEqualTo(1);
        var results = engine.getExecutionResults("hr.items", UUID.fromString(exec.executionId()), 10, null);
        assertThat(results.content().getFirst().diagnostics().getFirst().code()).isEqualTo("BULK_VERSION_CONFLICT");
        assertThat(statusInDb(1L)).isEqualTo("DRAFT");
    }

    @Test
    void querySelectionWithRealJpaExcludesIdsRollsBackDryRunAndCommitsConfirmed() {
        BulkOperationContext perItemCtx = context(BulkMode.UNIFORM_UPDATE, ActionCollectionAtomicity.PER_ITEM);

        BulkProposal proposal = engine.evaluateUniform(
                perItemCtx,
                new BulkUniformEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.QUERY, null, Map.of("all", true), List.of("3")),
                        List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("APPROVED")))));
        assertThat(proposal.status()).isEqualTo(BulkProposalStatus.READY);
        assertThat(proposal.totals().targetCount()).isEqualTo(2);
        assertThat(statusInDb(1L)).isEqualTo("DRAFT");
        assertThat(statusInDb(2L)).isEqualTo("DRAFT");

        BulkExecution exec = engine.confirm(perItemCtx, new BulkConfirmationRequest(proposal.proposalId()), "jpa-query-1");
        assertThat(exec.status()).isEqualTo(BulkExecutionStatus.COMPLETED);
        assertThat(exec.totals().confirmed()).isEqualTo(2);
        assertThat(statusInDb(1L)).isEqualTo("APPROVED");
        assertThat(statusInDb(2L)).isEqualTo("APPROVED");
        assertThat(statusInDb(3L)).isEqualTo("DRAFT");
        assertThat(versionInDb(1L)).isEqualTo(1L);
        assertThat(versionInDb(2L)).isEqualTo(1L);
        assertThat(versionInDb(3L)).isZero();
    }

    @Test
    void atomicDomainCommandHandlerWithRealJpaCommitsAndRollsBackCleanly() {
        BulkOperationContext atomicCmdCtx = new BulkOperationContext(
                "hr.items",
                "hr.items.jpa-approve-atomic",
                new CanonicalOperationRef("hr", "hr.items.jpa-approve-atomic", "/api/items/actions/jpa-approve", "POST"),
                BulkMode.DOMAIN_COMMAND,
                ActionCollectionAtomicity.ATOMIC,
                50,
                "default",
                "alice");

        BulkProposal okProp = engine.evaluateDomainCommand(
                atomicCmdCtx,
                new BulkCommandEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                List.of(new BulkTarget<>("1", "0"), new BulkTarget<>("2", "0")), null, null),
                        Map.of("targetStatus", "BATCH_APPROVED")));
        assertThat(okProp.status()).isEqualTo(BulkProposalStatus.READY);

        BulkExecution okExec = engine.confirm(
                atomicCmdCtx, new BulkConfirmationRequest(okProp.proposalId()), "jpa-atomic-cmd-ok");
        assertThat(okExec.status()).isEqualTo(BulkExecutionStatus.COMPLETED);
        assertThat(okExec.totals().confirmed()).isEqualTo(2);
        assertThat(statusInDb(1L)).isEqualTo("BATCH_APPROVED");
        assertThat(statusInDb(2L)).isEqualTo("BATCH_APPROVED");
        assertThat(versionInDb(1L)).isEqualTo(1L);
        assertThat(versionInDb(2L)).isEqualTo(1L);

        // Now fail mid-batch after flush and verify Hibernate rolls back both 1L and 2L cleanly
        BulkProposal failProp = engine.evaluateDomainCommand(
                atomicCmdCtx,
                new BulkCommandEvaluationRequest<>(
                        BulkExecutionMode.SYNC,
                        new BulkSelection<>(BulkSelectionMode.EXPLICIT,
                                List.of(new BulkTarget<>("1", "1"), new BulkTarget<>("2", "1")), null, null),
                        Map.of("targetStatus", "ROLLED_BACK_STATUS")));
        failAtomicHandlerAfterMutation.set(true);

        BulkExecution failExec = engine.confirm(
                atomicCmdCtx, new BulkConfirmationRequest(failProp.proposalId()), "jpa-atomic-cmd-fail");
        assertThat(failExec.status()).isEqualTo(BulkExecutionStatus.COMPLETED_WITH_ERRORS);
        assertThat(failExec.totals().confirmed()).isZero();
        assertThat(failExec.totals().notProcessed()).isEqualTo(2);
        assertThat(statusInDb(1L)).isEqualTo("BATCH_APPROVED");
        assertThat(statusInDb(2L)).isEqualTo("BATCH_APPROVED");
        assertThat(versionInDb(1L)).isEqualTo(1L);
        assertThat(versionInDb(2L)).isEqualTo(1L);
    }

    @Test
    void atomicSharedSingleConnectionHikariPoolDoesNotDeadlock() throws Exception {
        String dbName = "bulk_single_" + UUID.randomUUID().toString().replace("-", "");
        String jdbcUrl = "jdbc:h2:mem:" + dbName + ";DB_CLOSE_DELAY=-1;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE";
        JdbcDataSource setupDs = new JdbcDataSource();
        setupDs.setURL(jdbcUrl);
        setupDs.setUser("sa");
        setupDs.setPassword("");
        try (Connection conn = setupDs.getConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE SCHEMA IF NOT EXISTS praxis_bulk");
            stmt.execute("SET SCHEMA PUBLIC");
            stmt.execute("CREATE TABLE public.single_pool_item ("
                    + "id BIGINT PRIMARY KEY, version VARCHAR(32) NOT NULL, status VARCHAR(32) NOT NULL)");
            stmt.execute("INSERT INTO public.single_pool_item (id, version, status) VALUES (1, 'v1', 'DRAFT')");
        }
        Flyway.configure()
                .dataSource(setupDs)
                .schemas("praxis_bulk")
                .defaultSchema("praxis_bulk")
                .createSchemas(false)
                .locations("classpath:db/bulk/migration/h2")
                .load()
                .migrate();

        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(jdbcUrl);
        config.setUsername("sa");
        config.setPassword("");
        config.setMaximumPoolSize(1);
        config.setConnectionTimeout(2000L);
        HikariDataSource singlePool = new HikariDataSource(config);
        try {
            JdbcTemplate poolJdbc = new JdbcTemplate(singlePool);
            DataSourceTransactionManager hostTx = new DataSourceTransactionManager(singlePool);
            JdbcBulkStore sharedStore = new JdbcBulkStore(
                    new NamedParameterJdbcTemplate(singlePool),
                    new DataSourceTransactionManager(singlePool),
                    BulkSqlDialect.detect(singlePool, "praxis_bulk"),
                    mapper);

            PraxisBulkProperties poolProps = new PraxisBulkProperties();
            DefaultBulkDiagnosticTranslator poolTranslator = new DefaultBulkDiagnosticTranslator();
            SpringSyncBulkExecutor executor = new SpringSyncBulkExecutor(
                    hostTx, sharedStore, sharedStore, new BulkAuthorizationGuard() {}, poolTranslator, poolProps);
            assertThat(ReflectionTestUtils.getField(executor, "allowNestedLeaseRenewal")).isEqualTo(false);

            ObjectNode schema = (ObjectNode) mapper.readTree("""
                    {
                      "type": "object",
                      "properties": {
                        "code": { "type": "string" },
                        "status": { "type": "string" }
                      }
                    }
                    """);
            BulkEditableFields editable = BulkEditableFields.compile(
                    mapper, mapper.constructType(UpdateDto.class), schema,
                    io.swagger.v3.oas.models.SpecVersion.V31, Set.of());

            BulkDomainResourceAdapter<Long, Map<String, Object>> adapter = new BulkDomainResourceAdapter<>() {
                @Override public Map<String, Object> readFilter(JsonNode node) { return Map.of(); }
                @Override public List<Long> selectBulkIdentities(
                        Map<String, Object> f, Collection<Long> inc, Collection<Long> exc, int max) {
                    return inc == null ? List.of(1L) : List.copyOf(inc);
                }
                @Override public String currentVersion(Long id) {
                    var versions = poolJdbc.queryForList(
                            "SELECT version FROM public.single_pool_item WHERE id = ?", String.class, id);
                    return versions.isEmpty() ? null : versions.getFirst();
                }
                @Override public Candidate evaluate(
                        Long id, String expectedVersion, List<BulkFieldChange> changes,
                        ResourceMutationContext ctx, BulkEditableFields fields) {
                    String ver = currentVersion(id);
                    if (ver == null || !ver.equals(expectedVersion)) {
                        throw ResourceVersionPreconditionException.stale();
                    }
                    ObjectNode plan = mapper.createObjectNode();
                    for (BulkFieldChange c : changes) {
                        plan.set(c.field(), c.value());
                    }
                    return new Candidate(ver, mapper.createObjectNode().put("id", id), plan);
                }
                @Override public void update(
                        Long id, String expectedVersion, JsonNode candidate, ResourceMutationContext ctx) {
                    int updated = poolJdbc.update(
                            "UPDATE public.single_pool_item SET status = ?, version = 'v2' WHERE id = ? AND version = ?",
                            candidate.path("status").asText(), id, expectedVersion);
                    if (updated == 0) {
                        throw ResourceVersionPreconditionException.stale();
                    }
                }
                @Override public void discardEvaluationState() {}
            };

            @SuppressWarnings({"unchecked", "rawtypes"})
            BulkResourceBinding<Long, Map<String, Object>> binding = new BulkResourceBinding<>(
                    "hr.single", adapter, (BulkIdentityCodec) BulkIdentityCodecs.longs(), editable, Map.of(), Map.of());
            DefaultBulkOperationEngine poolEngine = new DefaultBulkOperationEngine(
                    sharedStore,
                    sharedStore,
                    key -> "hr.single".equals(key) ? Optional.of(binding) : Optional.empty(),
                    new BulkTenantScopeResolver() {
                        @Override public String currentTenantScope() { return "default"; }
                        @Override public String currentActor() { return "alice"; }
                    },
                    new BulkAuthorizationGuard() {},
                    new DefaultBulkIntentRedactor(mapper),
                    poolTranslator,
                    List.of(executor),
                    hostTx,
                    poolProps,
                    mapper,
                    null,
                    BulkMetricsRecorder.NOOP);

            BulkOperationContext atomicCtx = new BulkOperationContext(
                    "hr.single",
                    "hr.single.bulk.update",
                    new CanonicalOperationRef("hr", "hr.single.bulk.update", "/api/single/bulk/update", "POST"),
                    BulkMode.UNIFORM_UPDATE,
                    ActionCollectionAtomicity.ATOMIC,
                    50,
                    "default",
                    "alice");
            BulkProposal proposal = poolEngine.evaluateUniform(
                    atomicCtx,
                    new BulkUniformEvaluationRequest<>(
                            BulkExecutionMode.SYNC,
                            new BulkSelection<>(BulkSelectionMode.EXPLICIT, List.of(new BulkTarget<>("1", "v1")), null, null),
                            List.of(BulkFieldChange.set("status", mapper.getNodeFactory().textNode("APPROVED")))));
            BulkExecution exec = poolEngine.confirm(
                    atomicCtx, new BulkConfirmationRequest(proposal.proposalId()), "single-pool-atomic");
            assertThat(exec.status()).isEqualTo(BulkExecutionStatus.COMPLETED);
            assertThat(exec.totals().confirmed()).isEqualTo(1);
            assertThat(poolJdbc.queryForObject("SELECT status FROM public.single_pool_item WHERE id = 1", String.class))
                    .isEqualTo("APPROVED");
        } finally {
            singlePool.close();
        }
    }

    private BulkOperationContext context(BulkMode mode, ActionCollectionAtomicity atomicity) {
        String opId = mode == BulkMode.PER_ITEM_UPDATE ? "hr.items.bulk.update-items" : "hr.items.bulk.update";
        String path = mode == BulkMode.PER_ITEM_UPDATE ? "/api/items/bulk/update-items" : "/api/items/bulk/update";
        return new BulkOperationContext(
                "hr.items",
                opId,
                new CanonicalOperationRef("hr", opId, path, "POST"),
                mode,
                atomicity,
                50,
                "default",
                "alice");
    }

    private String statusInDb(long id) {
        return jdbcTemplate.queryForObject("SELECT status FROM public.bulk_jpa_item WHERE id = ?", String.class, id);
    }

    private String codeInDb(long id) {
        return jdbcTemplate.queryForObject("SELECT code FROM public.bulk_jpa_item WHERE id = ?", String.class, id);
    }

    private long versionInDb(long id) {
        return jdbcTemplate.queryForObject("SELECT version FROM public.bulk_jpa_item WHERE id = ?", Long.class, id);
    }
}
