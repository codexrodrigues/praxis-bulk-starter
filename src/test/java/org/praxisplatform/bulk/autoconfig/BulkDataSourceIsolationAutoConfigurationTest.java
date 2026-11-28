package org.praxisplatform.bulk.autoconfig;

import static org.assertj.core.api.Assertions.assertThat;

import javax.sql.DataSource;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.praxisplatform.bulk.api.BulkOperationEngine;
import org.praxisplatform.bulk.spi.BulkExecutionStore;
import org.praxisplatform.bulk.spi.BulkProposalStore;
import org.praxisplatform.bulk.store.jdbc.JdbcBulkStore;
import org.praxisplatform.bulk.store.memory.InMemoryBulkStore;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;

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
}
