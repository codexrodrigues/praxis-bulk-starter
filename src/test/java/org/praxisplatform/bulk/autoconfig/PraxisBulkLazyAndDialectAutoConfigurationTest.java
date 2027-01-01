package org.praxisplatform.bulk.autoconfig;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariDataSource;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.praxisplatform.bulk.autoconfig.PraxisBulkAutoConfiguration.BulkFlywayMigrationResult;
import org.praxisplatform.bulk.autoconfig.PraxisBulkAutoConfiguration.BulkMaintenanceScheduler;
import org.praxisplatform.bulk.engine.BulkMessageResolver;
import org.praxisplatform.bulk.model.StoredBulkProposal;
import org.praxisplatform.bulk.model.StoredBulkProposalItem;
import org.praxisplatform.bulk.model.WireIdType;
import org.praxisplatform.bulk.store.jdbc.BulkSqlDialect;
import org.praxisplatform.bulk.store.jdbc.JdbcBulkStore;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposalItemResult;
import org.praxisplatform.uischema.bulk.BulkProposalStatus;
import org.praxisplatform.uischema.bulk.BulkProposalTotals;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;
import org.springframework.boot.LazyInitializationBeanFactoryPostProcessor;
import org.springframework.boot.LazyInitializationExcludeFilter;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.context.MessageSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.MessageSource;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.support.StaticMessageSource;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

@Tag("unit")
class PraxisBulkLazyAndDialectAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    JacksonAutoConfiguration.class,
                    BulkDataSourceIsolationAutoConfiguration.class,
                    PraxisBulkAutoConfiguration.class
            ));

    @Test
    void infersDialectFromUrlWithoutOpeningConnectionsAndRespectsExplicitOverride() {
        assertThat(BulkSqlDialect.inferVendorFromUrl("jdbc:postgresql://db:5432/app"))
                .isEqualTo(BulkSqlDialect.Vendor.POSTGRESQL);
        assertThat(BulkSqlDialect.inferVendorFromUrl("jdbc:tc:postgresql:17:///app"))
                .isEqualTo(BulkSqlDialect.Vendor.POSTGRESQL);
        assertThat(BulkSqlDialect.inferVendorFromUrl("jdbc:p6spy:postgresql://db:5432/app"))
                .isEqualTo(BulkSqlDialect.Vendor.POSTGRESQL);
        assertThat(BulkSqlDialect.inferVendorFromUrl("jdbc:h2:mem:testdb"))
                .isEqualTo(BulkSqlDialect.Vendor.H2);
        assertThat(BulkSqlDialect.inferVendorFromUrl("jdbc:p6spy:h2:mem:testdb"))
                .isEqualTo(BulkSqlDialect.Vendor.H2);
        assertThat(BulkSqlDialect.inferVendorFromUrl("jdbc:mysql://db:3306/app"))
                .isEqualTo(BulkSqlDialect.Vendor.GENERIC);
        assertThat(BulkSqlDialect.inferVendorFromUrl("postgresql://not-jdbc"))
                .isEqualTo(BulkSqlDialect.Vendor.GENERIC);
        assertThat(BulkSqlDialect.inferVendorFromUrl("  ")).isEqualTo(BulkSqlDialect.Vendor.GENERIC);
        assertThat(BulkSqlDialect.inferVendorFromUrl(null)).isEqualTo(BulkSqlDialect.Vendor.GENERIC);

        BulkSqlDialect overridden = BulkSqlDialect.resolve(
                BulkSqlDialect.Vendor.POSTGRESQL, "jdbc:h2:mem:testdb", "bulk_ops");
        assertThat(overridden.vendor()).isEqualTo(BulkSqlDialect.Vendor.POSTGRESQL);
        assertThat(overridden.schema()).isEqualTo("bulk_ops");
    }

    @Test
    void bootsWithLazyInitializationAndStrictRoutingDataSourceWithoutCallingGetConnection() {
        AtomicInteger connectionAttempts = new AtomicInteger();

        runner.withBean("dataSource", DataSource.class, () -> failingRoutingDataSource(connectionAttempts))
                .withBean(LazyInitializationBeanFactoryPostProcessor.class)
                .withPropertyValues(
                        "spring.main.lazy-initialization=true",
                        "spring.datasource.url=jdbc:h2:mem:lazy_tenant_db",
                        "praxis.bulk.store=jdbc",
                        "praxis.bulk.maintenance.schedule-enabled=true",
                        "praxis.bulk.maintenance.fixed-delay=5m"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(connectionAttempts.get()).isZero();

                    assertThat(context.getBeanFactory().getBeanDefinition("bulkMaintenanceScheduler").isLazyInit())
                            .isFalse();
                    assertThat(context.getBeanFactory().containsSingleton("bulkMaintenanceScheduler"))
                            .isTrue();

                    BulkSqlDialect dialect = context.getBean(BulkSqlDialect.class);
                    assertThat(dialect.vendor()).isEqualTo(BulkSqlDialect.Vendor.H2);

                    BulkMaintenanceScheduler scheduler = context.getBean(BulkMaintenanceScheduler.class);
                    assertThat(scheduler.isRunning()).isTrue();

                    LazyInitializationExcludeFilter filter =
                            context.getBean(LazyInitializationExcludeFilter.class);
                    assertThat(filter.isExcluded(
                            "bulkMaintenanceScheduler", null, BulkMaintenanceScheduler.class)).isTrue();
                    assertThat(filter.isExcluded(
                            "bulkFlywayInitializer", null, BulkFlywayMigrationResult.class)).isTrue();
                    assertThat(filter.isExcluded("unrelatedBean", null, String.class)).isFalse();
                });
    }

    @Test
    void resolvesIsolatedPostgresDialectAndSchemaHintFromUrlWithoutOpeningConnections() {
        AtomicInteger connectionAttempts = new AtomicInteger();

        runner.withUserConfiguration(FailingDataSourceConfig.class)
                .withBean("connectionAttempts", AtomicInteger.class, () -> connectionAttempts)
                .withPropertyValues(
                        "spring.main.lazy-initialization=true",
                        "spring.datasource.url=jdbc:h2:mem:primary_db",
                        "praxis.bulk.datasource.isolation.enabled=false",
                        "praxis.bulk.datasource.url=jdbc:postgresql://offline.invalid:5432/bulk?currentSchema=bulk_ops",
                        "praxis.bulk.store=jdbc"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(connectionAttempts.get()).isZero();

                    BulkSqlDialect dialect = context.getBean(BulkSqlDialect.class);
                    assertThat(dialect.vendor()).isEqualTo(BulkSqlDialect.Vendor.POSTGRESQL);
                    assertThat(dialect.schema()).isEqualTo("bulk_ops");
                });
    }

    @Test
    void explicitDialectPropertyOverridesJdbcUrlInference() {
        AtomicInteger connectionAttempts = new AtomicInteger();

        runner.withBean("dataSource", DataSource.class, () -> failingRoutingDataSource(connectionAttempts))
                .withPropertyValues(
                        "spring.datasource.url=jdbc:h2:mem:override_db",
                        "praxis.bulk.dialect=POSTGRESQL",
                        "praxis.bulk.schema=custom_bulk",
                        "praxis.bulk.store=jdbc"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(connectionAttempts.get()).isZero();

                    BulkSqlDialect dialect = context.getBean(BulkSqlDialect.class);
                    assertThat(dialect.vendor()).isEqualTo(BulkSqlDialect.Vendor.POSTGRESQL);
                    assertThat(dialect.schema()).isEqualTo("custom_bulk");
                });
    }

    @Test
    void extractsConfiguredUrlFromDataSourceBeansWithoutOpeningConnections() {
        // 1. DriverManagerDataSource without spring.datasource.url or praxis.bulk.datasource.url
        runner.withBean("dataSource", DataSource.class, () -> {
                    DriverManagerDataSource ds = new DriverManagerDataSource("jdbc:postgresql://offline.invalid:5432/bulk");
                    return new DelegatingDataSource(ds);
                })
                .withPropertyValues("praxis.bulk.store=jdbc")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(BulkSqlDialect.class).vendor())
                            .isEqualTo(BulkSqlDialect.Vendor.POSTGRESQL);
                });

        // 2. HikariDataSource (unstarted/lazy) with p6spy H2 wrapper URL and no URL properties
        runner.withBean("dataSource", DataSource.class, () -> {
                    HikariDataSource hikari = new HikariDataSource();
                    hikari.setJdbcUrl("jdbc:p6spy:h2:mem:hikari_lazy_test");
                    return hikari;
                })
                .withPropertyValues("praxis.bulk.store=jdbc")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(BulkSqlDialect.class).vendor())
                            .isEqualTo(BulkSqlDialect.Vendor.H2);
                });

        // 3. Strict failing routing DataSource with no URL properties -> GENERIC with 0 getConnection() calls
        AtomicInteger connectionAttempts = new AtomicInteger();
        runner.withBean("dataSource", DataSource.class, () -> failingRoutingDataSource(connectionAttempts))
                .withPropertyValues("praxis.bulk.store=jdbc")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(connectionAttempts.get()).isZero();
                    assertThat(context.getBean(BulkSqlDialect.class).vendor())
                            .isEqualTo(BulkSqlDialect.Vendor.GENERIC);
                });
    }

    @Test
    void isolatesPraxisBulkMessageSourceFromGlobalAutowiringAndPreservesHostOverrides() {
        ApplicationContextRunner webStyleRunner = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        MessageSourceAutoConfiguration.class,
                        JacksonAutoConfiguration.class,
                        BulkDataSourceIsolationAutoConfiguration.class,
                        PraxisBulkAutoConfiguration.class
                ));

        // 1. Default Spring Boot MessageSourceAutoConfiguration + PraxisBulkAutoConfiguration: single MessageSource bean
        webStyleRunner.withPropertyValues("praxis.bulk.store=memory")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBeanNamesForType(MessageSource.class))
                            .containsExactly("messageSource");
                    assertThat(context.containsBean("praxisBulkMessageSource")).isFalse();
                    assertThat(context.getBeanProvider(MessageSource.class).getIfAvailable())
                            .isSameAs(context.getBean("messageSource", MessageSource.class));
                });

        // 2. Host override via @Bean("praxisBulkMessageSource") still takes effect
        webStyleRunner.withUserConfiguration(CustomBulkMessageSourceConfig.class)
                .withPropertyValues("praxis.bulk.store=memory")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    BulkMessageResolver resolver = context.getBean(BulkMessageResolver.class);
                    assertThat(resolver.resolve("praxis.bulk.error.version.conflict", "fallback"))
                            .isEqualTo("Custom bulk bundle override.");
                });

        // 3. Host override via @Bean("messageSource") still takes precedence over starter defaults
        webStyleRunner.withUserConfiguration(CustomHostMessageSourceConfig.class)
                .withPropertyValues("praxis.bulk.store=memory")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    BulkMessageResolver resolver = context.getBean(BulkMessageResolver.class);
                    assertThat(resolver.resolve("praxis.bulk.error.version.conflict", "fallback"))
                            .isEqualTo("Host messageSource override.");
                    assertThat(resolver.resolve("praxis.bulk.error.target.not.found", "fallback"))
                            .isEqualTo("Target resource was not found.");
                });
    }

    @Test
    void normalizesH2SchemaToNullUnlessJdbcUrlSpecifiesSchemaHintAndPreservesExplicitAndPostgresSchemas() {
        // 1. H2 URL + praxis.bulk.schema=praxis_bulk (without and with explicit praxis.bulk.dialect=H2)
        for (String[] props : new String[][]{
                {
                        "spring.datasource.url=jdbc:h2:mem:h2_norm_inferred",
                        "praxis.bulk.schema=praxis_bulk",
                        "praxis.bulk.store=jdbc"
                },
                {
                        "spring.datasource.url=jdbc:h2:mem:h2_norm_explicit",
                        "praxis.bulk.dialect=H2",
                        "praxis.bulk.schema=praxis_bulk",
                        "praxis.bulk.store=jdbc"
                }
        }) {
            AtomicInteger connectionAttempts = new AtomicInteger();
            runner.withBean("dataSource", DataSource.class, () -> failingRoutingDataSource(connectionAttempts))
                    .withPropertyValues(props)
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        assertThat(connectionAttempts.get()).isZero();
                        BulkSqlDialect dialect = context.getBean(BulkSqlDialect.class);
                        assertThat(dialect.vendor()).isEqualTo(BulkSqlDialect.Vendor.H2);
                        assertThat(dialect.schema()).isNull();
                        assertThat(dialect.table("praxis_bulk_proposal")).isEqualTo("praxis_bulk_proposal");
                    });
        }

        // Direct BulkSqlDialect.fromUrl / resolve(null, ...) normalizes H2 without ;SCHEMA=
        BulkSqlDialect inferredH2 = BulkSqlDialect.fromUrl("jdbc:h2:mem:direct_test", "praxis_bulk");
        assertThat(inferredH2.vendor()).isEqualTo(BulkSqlDialect.Vendor.H2);
        assertThat(inferredH2.schema()).isNull();
        assertThat(inferredH2.table("praxis_bulk_proposal")).isEqualTo("praxis_bulk_proposal");

        // 2. Explicit new BulkSqlDialect(Vendor.H2, "custom_schema") and resolve(Vendor.H2, ...) preserve custom schema
        BulkSqlDialect explicitConstructor = new BulkSqlDialect(BulkSqlDialect.Vendor.H2, "custom_schema");
        assertThat(explicitConstructor.vendor()).isEqualTo(BulkSqlDialect.Vendor.H2);
        assertThat(explicitConstructor.schema()).isEqualTo("custom_schema");
        assertThat(explicitConstructor.table("t")).isEqualTo("custom_schema.t");

        BulkSqlDialect explicitResolve = BulkSqlDialect.resolve(
                BulkSqlDialect.Vendor.H2, "jdbc:h2:mem:direct_test", "custom_schema");
        assertThat(explicitResolve.schema()).isEqualTo("custom_schema");
        assertThat(explicitResolve.table("t")).isEqualTo("custom_schema.t");

        // 3. H2 URL with ;SCHEMA=custom_h2 preserves custom_h2
        BulkSqlDialect hintedDirect = BulkSqlDialect.fromUrl(
                "jdbc:h2:mem:hinted_direct;SCHEMA=custom_h2", "custom_h2");
        assertThat(hintedDirect.vendor()).isEqualTo(BulkSqlDialect.Vendor.H2);
        assertThat(hintedDirect.schema()).isEqualTo("custom_h2");

        AtomicInteger hintedAttempts = new AtomicInteger();
        runner.withBean("dataSource", DataSource.class, () -> failingRoutingDataSource(hintedAttempts))
                .withPropertyValues(
                        "spring.datasource.url=jdbc:h2:mem:hinted_ctx;SCHEMA=custom_h2",
                        "praxis.bulk.store=jdbc"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(hintedAttempts.get()).isZero();
                    BulkSqlDialect dialect = context.getBean(BulkSqlDialect.class);
                    assertThat(dialect.vendor()).isEqualTo(BulkSqlDialect.Vendor.H2);
                    assertThat(dialect.schema()).isEqualTo("custom_h2");
                    assertThat(dialect.table("praxis_bulk_proposal")).isEqualTo("custom_h2.praxis_bulk_proposal");
                });

        // 3b. Explicit praxis.bulk.dialect=H2 + schema=custom_h2 + DataSource bean with ;SCHEMA=custom_h2 (no spring.datasource.url)
        runner.withBean("dataSource", DataSource.class,
                        () -> new DriverManagerDataSource(
                                "jdbc:h2:mem:bean_hinted;DB_CLOSE_DELAY=-1;SCHEMA=custom_h2", "sa", ""))
                .withPropertyValues(
                        "praxis.bulk.dialect=H2",
                        "praxis.bulk.schema=custom_h2",
                        "praxis.bulk.store=jdbc"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    BulkSqlDialect dialect = context.getBean(BulkSqlDialect.class);
                    assertThat(dialect.vendor()).isEqualTo(BulkSqlDialect.Vendor.H2);
                    assertThat(dialect.schema()).isEqualTo("custom_h2");
                    assertThat(dialect.table("praxis_bulk_proposal")).isEqualTo("custom_h2.praxis_bulk_proposal");
                });

        // 4. PostgreSQL preserves praxis_bulk
        AtomicInteger pgAttempts = new AtomicInteger();
        runner.withBean("dataSource", DataSource.class, () -> failingRoutingDataSource(pgAttempts))
                .withPropertyValues(
                        "spring.datasource.url=jdbc:postgresql://offline.invalid:5432/bulk",
                        "praxis.bulk.schema=praxis_bulk",
                        "praxis.bulk.store=jdbc"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(pgAttempts.get()).isZero();
                    BulkSqlDialect dialect = context.getBean(BulkSqlDialect.class);
                    assertThat(dialect.vendor()).isEqualTo(BulkSqlDialect.Vendor.POSTGRESQL);
                    assertThat(dialect.schema()).isEqualTo("praxis_bulk");
                });
    }

    @Test
    void h2FlywayAndJdbcBulkStoreBootAndPersistCleanlyWhenPostgresSchemaIsConfigured() {
        String jdbcUrl = "jdbc:h2:mem:e2e_h2_bulk_norm;DB_CLOSE_DELAY=-1;MODE=PostgreSQL";
        runner.withBean("dataSource", DataSource.class,
                        () -> new DriverManagerDataSource(jdbcUrl, "sa", ""))
                .withPropertyValues(
                        "spring.datasource.url=" + jdbcUrl,
                        "praxis.bulk.schema=praxis_bulk",
                        "praxis.bulk.flyway.enabled=true",
                        "praxis.bulk.store=jdbc"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    BulkSqlDialect dialect = context.getBean(BulkSqlDialect.class);
                    assertThat(dialect.vendor()).isEqualTo(BulkSqlDialect.Vendor.H2);
                    assertThat(dialect.schema()).isNull();

                    BulkFlywayMigrationResult migration = context.getBean(BulkFlywayMigrationResult.class);
                    assertThat(migration.migrationsExecuted()).isGreaterThanOrEqualTo(2);

                    JdbcBulkStore store = context.getBean(JdbcBulkStore.class);
                    ObjectMapper mapper = context.getBean(ObjectMapper.class);
                    UUID proposalId = UUID.randomUUID();
                    Instant now = Instant.now();
                    StoredBulkProposal proposal = new StoredBulkProposal(
                            proposalId,
                            "default",
                            "workforce.records",
                            "workforce.records.bulk.update",
                            new CanonicalOperationRef(
                                    "workforce", "workforce.records.bulk.update", "/records/bulk/update", "POST"),
                            BulkMode.UNIFORM_UPDATE,
                            BulkExecutionMode.SYNC,
                            ActionCollectionAtomicity.PER_ITEM,
                            BulkProposalStatus.READY,
                            "tester",
                            "corr-h2-e2e",
                            1,
                            new BulkProposalTotals(1, 1, 1, 0),
                            mapper.createObjectNode().put("field", "status"),
                            mapper.createObjectNode().put("status", "ACTIVE"),
                            List.of(),
                            List.of(),
                            now,
                            now.plusSeconds(300),
                            null
                    );
                    store.saveProposal(proposal, List.of(new StoredBulkProposalItem(
                            proposalId, 0, "101", WireIdType.INTEGER, "v1",
                            BulkProposalItemResult.Decision.EXECUTABLE,
                            mapper.createObjectNode().put("status", "ACTIVE"),
                            null, List.of())));
                    assertThat(store.findProposal("default", "workforce.records", proposalId))
                            .isPresent()
                            .get()
                            .satisfies(found -> assertThat(found.proposalId()).isEqualTo(proposalId));
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomBulkMessageSourceConfig {
        @Bean("praxisBulkMessageSource")
        MessageSource praxisBulkMessageSource() {
            StaticMessageSource source = new StaticMessageSource();
            source.addMessage("praxis.bulk.error.version.conflict", Locale.ENGLISH, "Custom bulk bundle override.");
            return source;
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomHostMessageSourceConfig {
        @Bean("messageSource")
        MessageSource messageSource() {
            StaticMessageSource source = new StaticMessageSource();
            source.addMessage("praxis.bulk.error.version.conflict", Locale.ENGLISH, "Host messageSource override.");
            return source;
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class FailingDataSourceConfig {
        @Bean
        DataSource dataSource(AtomicInteger connectionAttempts) {
            return failingRoutingDataSource(connectionAttempts);
        }
    }

    private static DataSource failingRoutingDataSource(AtomicInteger attempts) {
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (proxy, method, args) -> {
                    if ("getConnection".equals(method.getName())) {
                        attempts.incrementAndGet();
                        throw new IllegalStateException("Tenant context missing at startup");
                    }
                    if ("unwrap".equals(method.getName())) {
                        return proxy;
                    }
                    if ("isWrapperFor".equals(method.getName())) {
                        return false;
                    }
                    if ("toString".equals(method.getName())) {
                        return "StrictFailingRoutingDataSource";
                    }
                    if ("hashCode".equals(method.getName())) {
                        return System.identityHashCode(proxy);
                    }
                    if ("equals".equals(method.getName())) {
                        return args != null && args.length == 1 && proxy == args[0];
                    }
                    return null;
                });
    }
}
