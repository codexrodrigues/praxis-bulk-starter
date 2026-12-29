package org.praxisplatform.bulk.autoconfig;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.praxisplatform.bulk.autoconfig.PraxisBulkAutoConfiguration.BulkFlywayMigrationResult;
import org.praxisplatform.bulk.autoconfig.PraxisBulkAutoConfiguration.BulkMaintenanceScheduler;
import org.praxisplatform.bulk.store.jdbc.BulkSqlDialect;
import org.springframework.boot.LazyInitializationBeanFactoryPostProcessor;
import org.springframework.boot.LazyInitializationExcludeFilter;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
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
