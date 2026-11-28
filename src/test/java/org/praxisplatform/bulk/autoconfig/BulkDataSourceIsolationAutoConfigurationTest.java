package org.praxisplatform.bulk.autoconfig;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.swagger.v3.oas.annotations.Operation;
import jakarta.validation.Valid;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.praxisplatform.bulk.api.BulkOperationEngine;
import org.praxisplatform.bulk.engine.BulkMaintenanceService;
import org.praxisplatform.bulk.engine.DefaultBulkCapabilityContractProvider;
import org.praxisplatform.bulk.engine.SpringSyncBulkExecutor;
import org.praxisplatform.bulk.model.StoredBulkProposal;
import org.praxisplatform.bulk.spi.BulkExecutionStore;
import org.praxisplatform.bulk.spi.BulkIntentRedactor;
import org.praxisplatform.bulk.spi.BulkProposalStore;
import org.praxisplatform.bulk.spi.BulkResourceBinding;
import org.praxisplatform.bulk.spi.BulkTenantScopeResolver;
import org.praxisplatform.bulk.store.jdbc.JdbcBulkStore;
import org.praxisplatform.bulk.store.memory.InMemoryBulkStore;
import org.praxisplatform.bulk.web.AbstractBulkResourceController;
import org.praxisplatform.uischema.action.ActionCatalogService;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.action.ActionScope;
import org.praxisplatform.uischema.annotation.ApiGroup;
import org.praxisplatform.uischema.annotation.ApiResource;
import org.praxisplatform.uischema.annotation.BulkEditable;
import org.praxisplatform.uischema.annotation.BulkOperation;
import org.praxisplatform.uischema.annotation.WorkflowAction;
import org.praxisplatform.uischema.bulk.BulkCapabilityContractProvider;
import org.praxisplatform.uischema.bulk.BulkCommandEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkConfirmationRequest;
import org.praxisplatform.uischema.bulk.BulkDomainCommandAdapter;
import org.praxisplatform.uischema.bulk.BulkDomainResourceAdapter;
import org.praxisplatform.uischema.bulk.BulkEditableFields;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkIdentityCodec;
import org.praxisplatform.uischema.bulk.BulkIdentityCodecs;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposal;
import org.praxisplatform.uischema.bulk.BulkProposalStatus;
import org.praxisplatform.uischema.bulk.BulkProposalTotals;
import org.praxisplatform.uischema.bulk.BulkResourceOperation;
import org.praxisplatform.uischema.bulk.BulkResourceOperations;
import org.praxisplatform.uischema.capability.CapabilityService;
import org.praxisplatform.uischema.capability.ResourceStructuralCapabilities;
import org.praxisplatform.uischema.configuration.OpenApiUiSchemaAutoConfiguration;
import org.praxisplatform.uischema.filter.dto.GenericFilterDTO;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;
import org.praxisplatform.uischema.openapi.OpenApiDocumentService;
import org.praxisplatform.uischema.rest.response.RestApiResponse;
import org.praxisplatform.uischema.service.base.BaseResourceService;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration;
import org.springframework.boot.autoconfigure.web.servlet.WebMvcAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.test.web.servlet.result.MockMvcResultMatchers;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.PlatformTransactionManager;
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
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

@Tag("unit")
class BulkDataSourceIsolationAutoConfigurationTest {

    private final ApplicationContextRunner jdbcRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    DataSourceAutoConfiguration.class,
                    JdbcTemplateAutoConfiguration.class,
                    DataSourceTransactionManagerAutoConfiguration.class,
                    BulkDataSourceIsolationAutoConfiguration.class,
                    PraxisBulkAutoConfiguration.class
            ))
            .withBean(com.fasterxml.jackson.databind.ObjectMapper.class, com.fasterxml.jackson.databind.ObjectMapper::new);

    @Test
    void sharesHostPrimaryDataSourceByDefault() {
        jdbcRunner.withPropertyValues(
                        "spring.datasource.url=jdbc:h2:mem:host_shared;DB_CLOSE_DELAY=-1",
                        "spring.datasource.username=sa",
                        "spring.datasource.password="
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(DataSource.class);
                    assertThat(context).doesNotHaveBean("bulkDataSource");
                    assertThat(context).hasSingleBean(JdbcBulkStore.class);
                    assertThat(context).hasSingleBean(BulkProposalStore.class);
                    assertThat(context).hasSingleBean(BulkExecutionStore.class);
                    assertThat(context).hasSingleBean(BulkOperationEngine.class);
                });
    }

    @Test
    void isolatesBulkDataSourceWhilePreservingHostPrimaryBeans() {
        jdbcRunner.withPropertyValues(
                        "spring.datasource.url=jdbc:h2:mem:host_primary;DB_CLOSE_DELAY=-1",
                        "spring.datasource.username=sa",
                        "spring.datasource.password=",
                        "praxis.bulk.datasource.url=jdbc:h2:mem:bulk_isolated;DB_CLOSE_DELAY=-1",
                        "praxis.bulk.datasource.username=sa",
                        "praxis.bulk.datasource.password="
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(DataSource.class))
                            .isSameAs(context.getBean("dataSource", DataSource.class));
                    assertThat(context.getBean("bulkDataSource", DataSource.class))
                            .isNotSameAs(context.getBean("dataSource", DataSource.class));
                    assertThat(context.getBean(JdbcTemplate.class))
                            .isSameAs(context.getBean("jdbcTemplate", JdbcTemplate.class));
                    assertThat(context.getBean(PlatformTransactionManager.class))
                            .isSameAs(context.getBean("transactionManager", PlatformTransactionManager.class));
                    assertThat(context.containsBean("bulkTransactionManager")).isTrue();
                    assertThat(context).hasSingleBean(JdbcBulkStore.class);
                });
    }

    @Test
    void rejectsBulkDataSourceMatchingPrimaryUrlAndCredentials() {
        jdbcRunner.withPropertyValues(
                        "spring.datasource.url=jdbc:h2:mem:same_db;DB_CLOSE_DELAY=-1",
                        "spring.datasource.username=sa",
                        "spring.datasource.password=",
                        "praxis.bulk.datasource.url=jdbc:h2:mem:same_db;DB_CLOSE_DELAY=-1",
                        "praxis.bulk.datasource.username=sa",
                        "praxis.bulk.datasource.password="
                )
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .hasRootCauseMessage(
                                    "praxis.bulk.datasource must target an isolated database, schema, or role distinct from spring.datasource.");
                });
    }

    @Test
    void supportsInMemoryStoreWithoutAnyDataSource() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(PraxisBulkAutoConfiguration.class))
                .withBean(com.fasterxml.jackson.databind.ObjectMapper.class, com.fasterxml.jackson.databind.ObjectMapper::new)
                .withPropertyValues("praxis.bulk.store=memory")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(InMemoryBulkStore.class);
                    assertThat(context).hasSingleBean(BulkOperationEngine.class);
                });
    }

    @Test
    void flywayInitializerMigratesSharedSchemaWithPreExistingHostTables() throws Exception {
        String dbName = "shared_preexisting_" + UUID.randomUUID().toString().replace("-", "");
        String jdbcUrl = "jdbc:h2:mem:" + dbName + ";DB_CLOSE_DELAY=-1;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE";
        DriverManagerDataSource setupDs = new DriverManagerDataSource(jdbcUrl, "sa", "");
        try (Connection conn = setupDs.getConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE host_existing (id INT PRIMARY KEY)");
            stmt.execute("INSERT INTO host_existing (id) VALUES (1)");
        }

        jdbcRunner.withPropertyValues(
                        "spring.datasource.url=" + jdbcUrl,
                        "spring.datasource.username=sa",
                        "spring.datasource.password=",
                        "praxis.bulk.flyway.enabled=true"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    var migration = context.getBean(PraxisBulkAutoConfiguration.BulkFlywayMigrationResult.class);
                    assertThat(migration.migrationsExecuted()).isEqualTo(1);

                    BulkProposalStore proposalStore = context.getBean(BulkProposalStore.class);
                    UUID id = UUID.randomUUID();
                    Instant now = Instant.now();
                    ObjectMapper mapper = context.getBean(ObjectMapper.class);
                    proposalStore.saveProposal(
                            new StoredBulkProposal(
                                    id,
                                    "default",
                                    "hr.items",
                                    "hr.items.bulk.update",
                                    new CanonicalOperationRef("hr", "hr.items.bulk.update", "/api/items/bulk/update", "POST"),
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
                                    now,
                                    now.plusSeconds(600),
                                    null
                            ),
                            List.of()
                    );
                    assertThat(proposalStore.findProposal("default", "hr.items", id)).isPresent();
                });
    }

    @Test
    void tenantScopeResolverIgnoresUntrustedHeadersByDefaultAndTruncatesCorrelationId() {
        String longCorr = "corr-" + "x".repeat(200);
        MockHttpServletRequest req = new MockHttpServletRequest();
        req.addHeader("X-Tenant-Realm", "forged-realm");
        req.addHeader("X-Tenant-ID", "forged-tenant");
        req.addHeader("X-Correlation-ID", "  " + longCorr + "  ");
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(req));
        try {
            new ApplicationContextRunner()
                    .withConfiguration(AutoConfigurations.of(PraxisBulkAutoConfiguration.class))
                    .withBean(ObjectMapper.class, ObjectMapper::new)
                    .withPropertyValues("praxis.bulk.store=memory")
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        BulkTenantScopeResolver resolver = context.getBean(BulkTenantScopeResolver.class);
                        assertThat(resolver.currentTenantScope()).isEqualTo("default");
                        assertThat(resolver.currentCorrelationId()).hasSize(128);
                    });

            new ApplicationContextRunner()
                    .withConfiguration(AutoConfigurations.of(PraxisBulkAutoConfiguration.class))
                    .withBean(ObjectMapper.class, ObjectMapper::new)
                    .withPropertyValues(
                            "praxis.bulk.store=memory",
                            "praxis.bulk.trust-tenant-headers=true"
                    )
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        BulkTenantScopeResolver resolver = context.getBean(BulkTenantScopeResolver.class);
                        assertThat(resolver.currentTenantScope()).isEqualTo("forged-realm");
                    });
        } finally {
            RequestContextHolder.resetRequestAttributes();
        }
    }

    @Test
    void prefersPrimaryHostTransactionManagerOverConfigTransactionManager() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(PraxisBulkAutoConfiguration.class))
                .withUserConfiguration(DualHostTransactionManagersConfig.class)
                .withBean(ObjectMapper.class, ObjectMapper::new)
                .withPropertyValues("praxis.bulk.store=memory")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    PlatformTransactionManager expected =
                            context.getBean("appDomainTxManager", PlatformTransactionManager.class);
                    SpringSyncBulkExecutor executor = context.getBean(SpringSyncBulkExecutor.class);
                    assertThat(ReflectionTestUtils.getField(executor, "hostTransactionManager"))
                            .isSameAs(expected);
                });
    }

    @Test
    void maintenanceSchedulerStartsAndStopsCleanlyWhenOptedIn() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(PraxisBulkAutoConfiguration.class))
                .withBean(ObjectMapper.class, ObjectMapper::new)
                .withPropertyValues(
                        "praxis.bulk.store=memory",
                        "praxis.bulk.maintenance.schedule-enabled=true",
                        "praxis.bulk.maintenance.fixed-delay=1s"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    var scheduler = context.getBean(PraxisBulkAutoConfiguration.BulkMaintenanceScheduler.class);
                    assertThat(scheduler.isRunning()).isTrue();
                    scheduler.stop();
                    assertThat(scheduler.isRunning()).isFalse();
                });
    }

    @Test
    void wiresBulkCapabilityContractProviderIntoOpenApiCapabilityAndActionCatalog() {
        new WebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        WebMvcAutoConfiguration.class,
                        JacksonAutoConfiguration.class,
                        OpenApiUiSchemaAutoConfiguration.class,
                        PraxisBulkAutoConfiguration.class
                ))
                .withUserConfiguration(MetadataIntegrationTestConfig.class, AutoConfigItemsController.class)
                .withPropertyValues("praxis.bulk.store=memory")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(DefaultBulkCapabilityContractProvider.class);
                    assertThat(context).hasSingleBean(BulkCapabilityContractProvider.class);

                    CapabilityService capabilities = context.getBean(CapabilityService.class);
                    var snapshot = capabilities.collectionCapabilities("hr.items", "/api/items");
                    assertThat(snapshot.operations()).containsKeys("bulk-update", "bulk-update-items");
                    assertThat(snapshot.operations().get("bulk-update").bulk().editableFields().writableFields())
                            .containsExactly("department", "status");

                    ActionCatalogService actions = context.getBean(ActionCatalogService.class);
                    var collectionActions = actions.findCollectionActions("hr.items");
                    assertThat(collectionActions.actions()).hasSize(1);
                    assertThat(collectionActions.actions().getFirst().execution().bulk()).isNotNull();
                    assertThat(collectionActions.actions().getFirst().execution().bulk().parametersPointer())
                            .isEqualTo("/properties/parameters");
                });
    }

    @Test
    void markNonBulkPrimarySkipsConfigInfrastructureBeansAndVerifyDistinctAllowsDifferentCurrentSchema() throws Exception {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        BulkDataSourceIsolationAutoConfiguration.class,
                        PraxisBulkAutoConfiguration.class
                ))
                .withUserConfiguration(ConfigAndAppInfraConfig.class)
                .withBean(ObjectMapper.class, ObjectMapper::new)
                .withPropertyValues(
                        "spring.datasource.url=jdbc:h2:mem:app_ds;DB_CLOSE_DELAY=-1",
                        "spring.datasource.username=sa",
                        "spring.datasource.password=",
                        "praxis.bulk.datasource.url=jdbc:h2:mem:bulk_ds;DB_CLOSE_DELAY=-1",
                        "praxis.bulk.datasource.username=sa",
                        "praxis.bulk.datasource.password="
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(DataSource.class))
                            .isSameAs(context.getBean("appSecondaryDataSource", DataSource.class));
                    assertThat(context.getBean(PlatformTransactionManager.class))
                            .isSameAs(context.getBean("appSecondaryTxManager", PlatformTransactionManager.class));
                });

        // verifyDistinctFromPrimary permits shared PostgreSQL host/db when ?currentSchema= differs,
        // and rejects when both point to the same ?currentSchema=
        var props = new PraxisBulkProperties();
        props.getDatasource().setUsername("erp");
        props.getDatasource().setUrl("jdbc:postgresql://db:5432/erp?currentSchema=praxis_bulk");
        var diffSchemaEnv = new org.springframework.mock.env.MockEnvironment()
                .withProperty("spring.datasource.url", "jdbc:postgresql://db:5432/erp?currentSchema=public")
                .withProperty("spring.datasource.username", "erp");
        BulkDataSourceIsolationAutoConfiguration.verifyDistinctFromPrimary(
                props.getDatasource(), props, diffSchemaEnv, props.getDatasource().getUrl());

        var sameSchemaEnv = new org.springframework.mock.env.MockEnvironment()
                .withProperty("spring.datasource.url", "jdbc:postgresql://db:5432/erp?currentSchema=praxis_bulk")
                .withProperty("spring.datasource.username", "erp");
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                BulkDataSourceIsolationAutoConfiguration.verifyDistinctFromPrimary(
                        props.getDatasource(), props, sameSchemaEnv, props.getDatasource().getUrl()))
                .isInstanceOf(IllegalStateException.class);

        // Case-insensitive schema comparison + comma-separated search_path list
        var upperCaseSameEnv = new org.springframework.mock.env.MockEnvironment()
                .withProperty("spring.datasource.url", "jdbc:postgresql://db:5432/erp?currentSchema=PRAXIS_BULK,public")
                .withProperty("spring.datasource.username", "erp");
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                BulkDataSourceIsolationAutoConfiguration.verifyDistinctFromPrimary(
                        props.getDatasource(), props, upperCaseSameEnv, props.getDatasource().getUrl()))
                .isInstanceOf(IllegalStateException.class);

        assertThat(BulkDataSourceIsolationAutoConfiguration.extractSchemaHint(
                "jdbc:postgresql://db:5432/erp?currentSchema=praxis_bulk,public")).isEqualTo("praxis_bulk");
        assertThat(BulkDataSourceIsolationAutoConfiguration.extractSchemaHint(
                "jdbc:postgresql://db:5432/erp?currentSchema=praxis_bulk%2Cpublic")).isEqualTo("praxis_bulk");
        String effectiveFromUrlHint = ReflectionTestUtils.invokeMethod(
                PraxisBulkAutoConfiguration.class, "resolveEffectiveSchema", props);
        assertThat(effectiveFromUrlHint).isEqualTo("praxis_bulk");
    }

    @Test
    void configuresNestedLeaseRenewalOnlyWhenStoreIsIsolatedFromHostDataSource() {
        jdbcRunner.withPropertyValues(
                        "spring.datasource.url=jdbc:h2:mem:shared_nested_lease;DB_CLOSE_DELAY=-1",
                        "spring.datasource.username=sa",
                        "spring.datasource.password="
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(ReflectionTestUtils.getField(
                            context.getBean(SpringSyncBulkExecutor.class), "allowNestedLeaseRenewal"))
                            .isEqualTo(false);
                });

        jdbcRunner.withPropertyValues(
                        "spring.datasource.url=jdbc:h2:mem:host_nested_lease;DB_CLOSE_DELAY=-1",
                        "spring.datasource.username=sa",
                        "spring.datasource.password=",
                        "praxis.bulk.datasource.url=jdbc:h2:mem:bulk_nested_lease;DB_CLOSE_DELAY=-1",
                        "praxis.bulk.datasource.username=sa",
                        "praxis.bulk.datasource.password="
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(ReflectionTestUtils.getField(
                            context.getBean(SpringSyncBulkExecutor.class), "allowNestedLeaseRenewal"))
                            .isEqualTo(true);
                });

        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(PraxisBulkAutoConfiguration.class))
                .withBean(ObjectMapper.class, ObjectMapper::new)
                .withPropertyValues("praxis.bulk.store=memory")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(ReflectionTestUtils.getField(
                            context.getBean(SpringSyncBulkExecutor.class), "allowNestedLeaseRenewal"))
                            .isEqualTo(true);
                });
    }

    @Test
    void disabledBulkAutoConfigurationBootsCleanlyFailsClosedAndNormalizesLongActors() {
        new WebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        WebMvcAutoConfiguration.class,
                        JacksonAutoConfiguration.class,
                        OpenApiUiSchemaAutoConfiguration.class,
                        BulkDataSourceIsolationAutoConfiguration.class,
                        PraxisBulkAutoConfiguration.class
                ))
                .withUserConfiguration(MetadataIntegrationTestConfig.class, AutoConfigItemsController.class)
                .withPropertyValues("praxis.bulk.enabled=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(BulkOperationEngine.class);
                    assertThat(context).doesNotHaveBean(DataSource.class);
                    assertThat(context).doesNotHaveBean(JdbcBulkStore.class);
                    assertThat(context).doesNotHaveBean(BulkMaintenanceService.class);
                    assertThat(context).doesNotHaveBean(PraxisBulkAutoConfiguration.BulkFlywayMigrationResult.class);

                    CapabilityService capabilities = context.getBean(CapabilityService.class);
                    var snapshot = capabilities.collectionCapabilities("hr.items", "/api/items");
                    assertThat(snapshot.operations()).doesNotContainKeys("bulk-update", "bulk-update-items");

                    ActionCatalogService actions = context.getBean(ActionCatalogService.class);
                    var collectionActions = actions.findCollectionActions("hr.items");
                    assertThat(collectionActions.actions().getFirst().execution().bulk()).isNull();

                    MockMvc mvc = MockMvcBuilders.webAppContextSetup(context).build();
                    mvc.perform(MockMvcRequestBuilders.post("/api/items/bulk/update/evaluation")
                                    .contentType(MediaType.APPLICATION_JSON)
                                    .content("""
                                            {
                                              "executionMode": "SYNC",
                                              "selection": { "mode": "EXPLICIT", "targets": [ { "id": "1", "expectedVersion": "v1" } ] },
                                              "changes": [ { "field": "status", "operator": "SET", "value": "OK" } ]
                                            }
                                            """))
                            .andExpect(MockMvcResultMatchers.status().isServiceUnavailable())
                            .andExpect(MockMvcResultMatchers.jsonPath("$.errors[0].code").value("BULK_UNAVAILABLE"));

                    mvc.perform(MockMvcRequestBuilders.post("/api/items/bulk/update")
                                    .header("Idempotency-Key", "k-disabled")
                                    .contentType(MediaType.APPLICATION_JSON)
                                    .content("{\"proposalId\":\"" + UUID.randomUUID() + "\"}"))
                            .andExpect(MockMvcResultMatchers.status().isServiceUnavailable())
                            .andExpect(MockMvcResultMatchers.jsonPath("$.errors[0].code").value("BULK_UNAVAILABLE"));

                    mvc.perform(MockMvcRequestBuilders.get(
                                            "/api/items/bulk/proposals/{id}/results", UUID.randomUUID())
                                    .param("size", "-5"))
                            .andExpect(MockMvcResultMatchers.status().isServiceUnavailable())
                            .andExpect(MockMvcResultMatchers.jsonPath("$.errors[0].code").value("BULK_UNAVAILABLE"));

                    BulkTenantScopeResolver tenantResolver = context.getBean(BulkTenantScopeResolver.class);
                    String prefix = "cn=enterprise-service-account-".repeat(6);
                    String actorA = prefix + "-tenant-a";
                    String actorB = prefix + "-tenant-b";
                    try {
                        SecurityContextHolder.getContext().setAuthentication(
                                new UsernamePasswordAuthenticationToken(actorA, "N/A", List.of()));
                        String normalizedA = tenantResolver.currentActor();
                        SecurityContextHolder.getContext().setAuthentication(
                                new UsernamePasswordAuthenticationToken(actorB, "N/A", List.of()));
                        String normalizedB = tenantResolver.currentActor();
                        assertThat(normalizedA).hasSize(160);
                        assertThat(normalizedB).hasSize(160);
                        assertThat(normalizedA).isNotEqualTo(normalizedB);
                    } finally {
                        SecurityContextHolder.clearContext();
                    }
                });

        // Disabled mode must also boot cleanly without an ObjectMapper bean
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        BulkDataSourceIsolationAutoConfiguration.class,
                        PraxisBulkAutoConfiguration.class
                ))
                .withPropertyValues("praxis.bulk.enabled=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean(BulkIntentRedactor.class);
                    assertThat(context).hasSingleBean(BulkOperationEngine.class);
                });
    }

    @Configuration
    static class ConfigAndAppInfraConfig {
        @Bean(name = "configDataSource")
        DataSource configDataSource() {
            return new DriverManagerDataSource("jdbc:h2:mem:cfg_ds;DB_CLOSE_DELAY=-1", "sa", "");
        }

        @Bean(name = "appSecondaryDataSource")
        DataSource appSecondaryDataSource() {
            return new DriverManagerDataSource("jdbc:h2:mem:app_ds;DB_CLOSE_DELAY=-1", "sa", "");
        }

        @Bean(name = "configTransactionManager")
        PlatformTransactionManager configTransactionManager() {
            return new StubTxManager();
        }

        @Bean(name = "appSecondaryTxManager")
        PlatformTransactionManager appSecondaryTxManager() {
            return new StubTxManager();
        }
    }

    @Configuration
    static class DualHostTransactionManagersConfig {

        @Bean(name = "configTransactionManager")
        PlatformTransactionManager configTransactionManager() {
            return new StubTxManager();
        }

        @Bean(name = "appDomainTxManager")
        @Primary
        PlatformTransactionManager appDomainTxManager() {
            return new StubTxManager();
        }
    }

    private static final class StubTxManager extends AbstractPlatformTransactionManager {
        @Override protected Object doGetTransaction() throws TransactionException { return new Object(); }
        @Override protected void doBegin(Object transaction, TransactionDefinition definition) {}
        @Override protected void doCommit(DefaultTransactionStatus status) {}
        @Override protected void doRollback(DefaultTransactionStatus status) {}
    }

    @Configuration
    static class MetadataIntegrationTestConfig {
        @Bean
        OpenApiDocumentService openApiDocumentService(ObjectMapper mapper) throws Exception {
            ObjectNode root = mapper.createObjectNode();
            root.put("openapi", "3.1.0");
            root.putObject("components").putObject("schemas").putObject("BulkGeneric")
                    .put("type", "object").putObject("properties").putObject("ok").put("type", "boolean");
            ObjectNode paths = root.putObject("paths");

            ObjectNode putSchema = (ObjectNode) mapper.readTree("""
                    {
                      "type": "object",
                      "properties": {
                        "department": { "type": ["string", "null"] },
                        "status": { "type": "string" }
                      }
                    }
                    """);
            ObjectNode evalCmdSchema = (ObjectNode) mapper.readTree("""
                    {
                      "type": "object",
                      "properties": {
                        "parameters": { "type": "object", "properties": { "reason": { "type": "string" } } }
                      }
                    }
                    """);
            ObjectNode objSchema = mapper.createObjectNode().put("type", "object");

            addOp(paths, "/api/items/{id}", "put", "hr.items.update", putSchema);
            addOp(paths, "/api/items/bulk/update/evaluation", "post", "hr.items.bulk.update.evaluate", objSchema);
            addOp(paths, "/api/items/bulk/update", "post", "hr.items.bulk.update", objSchema);
            addOp(paths, "/api/items/bulk/update-items/evaluation", "post", "hr.items.bulk.update-items.evaluate", objSchema);
            addOp(paths, "/api/items/bulk/update-items", "post", "hr.items.bulk.update-items", objSchema);
            addOp(paths, "/api/items/bulk/proposals/{proposalId}", "get", "hr.items.bulk.proposal", null);
            addOp(paths, "/api/items/bulk/proposals/{proposalId}/results", "get", "hr.items.bulk.proposal-results", null);
            addOp(paths, "/api/items/bulk/executions/{executionId}", "get", "hr.items.bulk.execution", null);
            addOp(paths, "/api/items/bulk/executions/{executionId}/results", "get", "hr.items.bulk.execution-results", null);
            addOp(paths, "/api/items/bulk/executions/{executionId}/cancel", "post", "hr.items.bulk.cancel", null);
            addOp(paths, "/api/items/actions/bulk-approve/evaluation", "post", "hr.items.bulk-approve.evaluate", evalCmdSchema);
            addOp(paths, "/api/items/actions/bulk-approve", "post", "hr.items.bulk-approve", objSchema);

            return new OpenApiDocumentService() {
                @Override public String resolveGroupFromPath(String path) { return "hr"; }
                @Override public JsonNode getDocumentForGroup(String groupName) { return root.deepCopy(); }
                @Override public JsonNode getDocumentForGroupStrict(String groupName) { return root.deepCopy(); }
                @Override public String getOrComputeSchemaHash(String id, Supplier<JsonNode> supplier) { return "h"; }
                @Override public void clearCaches() {}
            };
        }

        @Bean
        @SuppressWarnings({"unchecked", "rawtypes"})
        BulkResourceBinding<Long, AutoItemFilter> itemsBulkResourceBinding(ObjectMapper mapper) throws Exception {
            ObjectNode putSchema = (ObjectNode) mapper.readTree("""
                    {
                      "type": "object",
                      "properties": {
                        "department": { "type": ["string", "null"] },
                        "status": { "type": "string" }
                      }
                    }
                    """);
            BulkEditableFields editable = BulkEditableFields.compile(
                    mapper,
                    mapper.constructType(AutoItemUpdateDto.class),
                    putSchema,
                    io.swagger.v3.oas.models.SpecVersion.V31,
                    java.util.Set.of());
            return new BulkResourceBinding<>(
                    "hr.items",
                    Mockito.mock(BulkDomainResourceAdapter.class),
                    (BulkIdentityCodec) BulkIdentityCodecs.longs(),
                    editable,
                    Map.of("hr.items.bulk-approve", Mockito.mock(BulkDomainCommandAdapter.class)));
        }

        private static void addOp(
                ObjectNode paths, String path, String method, String opId, ObjectNode requestSchema) {
            ObjectNode pathNode = paths.has(path) ? (ObjectNode) paths.get(path) : paths.putObject(path);
            ObjectNode op = pathNode.putObject(method);
            op.put("operationId", opId);
            if (requestSchema != null) {
                op.putObject("requestBody").putObject("content")
                        .putObject("application/json").set("schema", requestSchema.deepCopy());
            }
            op.putObject("responses").putObject("200").putObject("content")
                    .putObject("application/json").putObject("schema").put("$ref", "#/components/schemas/BulkGeneric");
        }
    }

    public static class AutoItemDto {
        public Long id;
        public String department;
        public String status;
    }

    public static class AutoItemFilter implements GenericFilterDTO {}

    public static class AutoItemCreateDto {
        public String status;
    }

    public static class AutoItemUpdateDto {
        @BulkEditable(allowClear = true)
        public String department;
        @BulkEditable
        public String status;
    }

    public record AutoApproveParams(String reason) {}

    @RestController
    @ApiGroup("hr")
    @ApiResource(value = "/api/items", resourceKey = "hr.items")
    @BulkResourceOperations(updateSourceOperationId = "hr.items.update")
    static class AutoConfigItemsController
            extends AbstractBulkResourceController<AutoItemDto, Long, AutoItemFilter, AutoItemCreateDto, AutoItemUpdateDto> {

        private final BaseResourceService<AutoItemDto, Long, AutoItemFilter, AutoItemCreateDto, AutoItemUpdateDto> service;

        @SuppressWarnings("unchecked")
        AutoConfigItemsController() {
            this.service = Mockito.mock(BaseResourceService.class);
            Mockito.when(service.getIdFieldName()).thenReturn("id");
            Mockito.when(service.getStructuralCapabilities()).thenReturn(ResourceStructuralCapabilities.unsupported());
        }

        @Override
        protected BaseResourceService<AutoItemDto, Long, AutoItemFilter, AutoItemCreateDto, AutoItemUpdateDto> getService() {
            return service;
        }

        @Override
        protected Long getResponseId(AutoItemDto dto) {
            return dto == null ? null : dto.id;
        }

        @Override
        @PutMapping("/{id}")
        @BulkResourceOperation(BulkResourceOperation.Role.UPDATE_SOURCE)
        @Operation(operationId = "hr.items.update")
        public ResponseEntity<RestApiResponse<AutoItemDto>> update(
                @PathVariable Long id,
                @Valid @RequestBody AutoItemUpdateDto dto
        ) {
            return ResponseEntity.ok(RestApiResponse.success(new AutoItemDto(), null));
        }

        @PostMapping("/actions/bulk-approve/evaluation")
        @Operation(operationId = "hr.items.bulk-approve.evaluate")
        public ResponseEntity<RestApiResponse<BulkProposal>> evaluateApprove(
                @RequestBody BulkCommandEvaluationRequest<AutoApproveParams, String, AutoItemFilter> request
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
                atomicity = ActionCollectionAtomicity.ATOMIC
        )
        @Operation(operationId = "hr.items.bulk-approve")
        public ResponseEntity<RestApiResponse<BulkExecution>> confirmApprove(
                @RequestBody BulkConfirmationRequest request,
                @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey
        ) {
            return confirmBulkDomainCommand("approveSelected", request, idempotencyKey);
        }
    }
}
