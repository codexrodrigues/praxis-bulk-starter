package org.praxisplatform.bulk.autoconfig;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.praxisplatform.bulk.model.StoredBulkProposal;
import org.praxisplatform.bulk.spi.BulkProposalStore;
import org.praxisplatform.bulk.test.NeonTestDatabase;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.bulk.BulkApprovalPolicy;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposalStatus;
import org.praxisplatform.uischema.bulk.BulkProposalTotals;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;

@Tag("neon")
class BulkFlywayNeonIT {

    @Test
    void flywayInitializerMigratesSharedSchemaWithPreExistingHostTables() throws Exception {
        try (NeonTestDatabase database = NeonTestDatabase.open()) {
            String schema = database.bulkSchema();
            JdbcTemplate owner = new JdbcTemplate(database.ownerDataSource());
            String hostTable = schema + ".host_existing";
            owner.execute("CREATE TABLE " + hostTable + " (id INTEGER PRIMARY KEY)");
            owner.update("INSERT INTO " + hostTable + " (id) VALUES (1)");

            ApplicationContextRunner runner = new ApplicationContextRunner()
                    .withConfiguration(AutoConfigurations.of(PraxisBulkAutoConfiguration.class))
                    .withBean(ObjectMapper.class, ObjectMapper::new)
                    .withPropertyValues("praxis.bulk.schema=" + schema);
            runner.withBean("dataSource", DataSource.class, database::ownerDataSource, bean -> bean.setDestroyMethodName(""))
                    .withPropertyValues("praxis.bulk.flyway.enabled=true")
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        var migration = context.getBean(PraxisBulkAutoConfiguration.BulkFlywayMigrationResult.class);
                        assertThat(migration.migrationsExecuted()).isEqualTo(2);
                    });
            assertThat(owner.queryForList("SELECT id FROM " + hostTable, Integer.class)).containsExactly(1);
            assertThat(owner.queryForList("SELECT version FROM " + schema
                    + ".praxis_bulk_flyway_history WHERE type = 'BASELINE'", String.class)).containsExactly("0");

            database.grantRuntimeBulkAccess();
            runner.withBean("dataSource", DataSource.class, database::runtimeDataSource, bean -> bean.setDestroyMethodName(""))
                    .withPropertyValues("praxis.bulk.flyway.enabled=false")
                    .run(context -> {
                        assertThat(context).hasNotFailed();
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
                                        null,
                                        BulkApprovalPolicy.FOUR_EYES
                                ),
                                List.of()
                        );
                        var loaded = proposalStore.findProposal("default", "hr.items", id);
                        assertThat(loaded).isPresent();
                        assertThat(loaded.orElseThrow().effectiveApprovalPolicy()).isEqualTo(BulkApprovalPolicy.FOUR_EYES);
                    });
        }
    }
}
