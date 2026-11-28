package org.praxisplatform.bulk.test;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;

/** Per-test schemas inside the direct Neon endpoint assigned and attested by the gate runner. */
public final class NeonTestDatabase implements AutoCloseable {

    private final String jdbcUrl;
    private final String ownerUser;
    private final String runtimeUser;
    private final String runtimePassword;
    private final String endpointId;
    private final String branchId;
    private final String suffix = UUID.randomUUID().toString().replace("-", "");
    private final String bulkSchema = "bulk_it_" + suffix;
    private final String domainSchema = "domain_it_" + suffix;
    private final HikariDataSource owner;
    private HikariDataSource runtime;
    private boolean schemasCreated;

    private NeonTestDatabase() {
        endpointId = required("BULK_NEON_ENDPOINT_ID");
        branchId = required("BULK_NEON_BRANCH_ID");
        jdbcUrl = required("BULK_NEON_JDBC_URL");
        validateEndpoint();
        ownerUser = required("BULK_NEON_OWNER_USER");
        runtimeUser = required("BULK_NEON_RUNTIME_USER");
        runtimePassword = required("BULK_NEON_RUNTIME_PASSWORD");
        if (ownerUser.equals(runtimeUser)) {
            throw new IllegalStateException("Assign distinct owner and runtime identities.");
        }
        owner = pool(ownerUser, required("BULK_NEON_OWNER_PASSWORD"), 2);
    }

    public static NeonTestDatabase open() throws SQLException {
        var database = new NeonTestDatabase();
        try {
            database.runtime = database.runtimePool(10);
            database.verifySession(database.owner, database.ownerUser, false);
            database.verifySession(database.runtime, database.runtimeUser, true);
            database.createSchemas();
            return database;
        } catch (SQLException | RuntimeException failure) {
            try {
                database.close();
            } catch (SQLException | RuntimeException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    public DataSource ownerDataSource() {
        return owner;
    }

    public DataSource runtimeDataSource() {
        return runtime;
    }

    public String domainSchema() {
        return domainSchema;
    }

    public String bulkSchema() {
        return bulkSchema;
    }

    /** An independent application pool for the single-connection transaction test. */
    public HikariDataSource runtimePool(int maximumPoolSize) {
        return pool(runtimeUser, runtimePassword, maximumPoolSize);
    }

    private HikariDataSource pool(String user, String password, int maximumPoolSize) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(jdbcUrl);
        config.setUsername(user);
        config.setPassword(password);
        config.setMaximumPoolSize(maximumPoolSize);
        config.setMinimumIdle(0);
        config.setConnectionInitSql("SET search_path TO " + domainSchema);
        return new HikariDataSource(config);
    }

    private static String required(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Missing Neon test assignment: " + name);
        }
        return value;
    }

    private void validateEndpoint() {
        if (!endpointId.matches("ep-[a-z0-9-]+") || endpointId.endsWith("-pooler")
                || !branchId.matches("br-[a-z0-9-]+") || !jdbcUrl.startsWith("jdbc:postgresql://")) {
            throw new IllegalStateException("Invalid Neon test assignment.");
        }
        URI address;
        try {
            address = URI.create(jdbcUrl.substring("jdbc:".length()));
        } catch (IllegalArgumentException invalid) {
            throw new IllegalStateException("Invalid Neon JDBC address.");
        }
        String host = address.getHost();
        if (host == null || !host.startsWith(endpointId + ".") || !host.endsWith(".neon.tech")
                || address.getRawUserInfo() != null || address.getRawFragment() != null
                || (address.getPort() != -1 && address.getPort() != 5432)
                || !address.getRawPath().matches("/[A-Za-z0-9_-]+") || address.getRawQuery() == null) {
            throw new IllegalStateException("Expected the assigned direct Neon endpoint on the PostgreSQL port.");
        }
        Set<String> options = new HashSet<>();
        Set<String> allowed = Set.of("sslmode=verify-full",
                "sslfactory=org.postgresql.ssl.DefaultJavaSSLFactory", "channelBinding=require");
        for (String option : address.getRawQuery().split("&", -1)) {
            if (!allowed.contains(option) || !options.add(option)) {
                throw new IllegalStateException("Unexpected or duplicate JDBC option in Neon assignment.");
            }
        }
        if (!options.contains("sslmode=verify-full")) {
            throw new IllegalStateException("The assigned endpoint requires verified TLS.");
        }
    }

    private void verifySession(DataSource source, String user, boolean runtimeSession) throws SQLException {
        try (Connection connection = source.getConnection();
             var query = connection.prepareStatement("""
                     SELECT current_user, current_setting('neon.branch_id', true), current_setting('neon.endpoint_id', true),
                            r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls,
                            pg_has_role(current_user, ?, 'MEMBER'), has_database_privilege(current_database(), 'CREATE')
                     FROM pg_roles r WHERE r.rolname = session_user
                     """)) {
            query.setString(1, ownerUser);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !user.equals(rows.getString(1))
                        || connection.getMetaData().getDatabaseMajorVersion() != 17) {
                    throw new IllegalStateException("Expected PostgreSQL 17 and the assigned session identity.");
                }
                String sqlBranch = rows.getString(2);
                String sqlEndpoint = rows.getString(3);
                verifySetting(sqlBranch, branchId);
                verifySetting(sqlEndpoint, endpointId);
                if (runtimeSession && (rows.getBoolean(4) || rows.getBoolean(5) || rows.getBoolean(6))) {
                    throw new IllegalStateException("Runtime identity has administrative or owner privileges.");
                }
                System.out.printf("Neon test attestation: role=%s PG=17 TLS=verify-full branch=%s (%s) endpoint=%s (%s)%n",
                        runtimeSession ? "runtime" : "owner", branchId, attestationSource(sqlBranch),
                        endpointId, attestationSource(sqlEndpoint));
            }
        }
    }

    private static void verifySetting(String actual, String assigned) {
        if (actual != null && !actual.isBlank() && !actual.equals(assigned)) {
            throw new IllegalStateException("Neon session disagrees with the control-plane assignment.");
        }
    }

    private static String attestationSource(String sqlSetting) {
        return sqlSetting == null || sqlSetting.isBlank() ? "runner" : "runner+SQL";
    }

    private void createSchemas() throws SQLException {
        try (Connection connection = owner.getConnection(); Statement sql = connection.createStatement()) {
            connection.setAutoCommit(false);
            String runtimeRole = sql.enquoteIdentifier(runtimeUser, true);
            sql.execute("CREATE SCHEMA " + domainSchema);
            sql.execute("CREATE SCHEMA " + bulkSchema);
            sql.execute("REVOKE ALL ON SCHEMA " + domainSchema + ", " + bulkSchema + " FROM PUBLIC");
            sql.execute("GRANT USAGE ON SCHEMA " + domainSchema + ", " + bulkSchema + " TO " + runtimeRole);
            connection.commit();
            schemasCreated = true;
        }
        try (Connection connection = runtime.getConnection(); var query = connection.prepareStatement("""
                SELECT current_schema() = ?, has_schema_privilege(?, 'CREATE'), has_schema_privilege(?, 'CREATE')
                """)) {
            query.setString(1, domainSchema);
            query.setString(2, domainSchema);
            query.setString(3, bulkSchema);
            try (var result = query.executeQuery()) {
                if (!result.next() || !result.getBoolean(1) || result.getBoolean(2) || result.getBoolean(3)) {
                    throw new IllegalStateException("The runtime must use its domain search path without schema ownership.");
                }
            }
        }
    }

    public void migrateBulk() throws SQLException {
        Flyway.configure().dataSource(owner).schemas(bulkSchema).defaultSchema(bulkSchema)
                .createSchemas(false).locations("classpath:db/bulk/migration/postgresql")
                .table("praxis_bulk_flyway_history").load().migrate();
        grantRuntimeBulkAccess();
    }

    public void grantRuntimeBulkAccess() throws SQLException {
        try (Connection connection = owner.getConnection(); Statement sql = connection.createStatement()) {
            String role = sql.enquoteIdentifier(runtimeUser, true);
            sql.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON " + bulkSchema + ".praxis_bulk_proposal, "
                    + bulkSchema + ".praxis_bulk_proposal_item, " + bulkSchema + ".praxis_bulk_execution, "
                    + bulkSchema + ".praxis_bulk_execution_item TO " + role);
        }
    }

    public void grantRuntimeDomainAccess() throws SQLException {
        try (Connection connection = owner.getConnection(); Statement sql = connection.createStatement()) {
            String role = sql.enquoteIdentifier(runtimeUser, true);
            sql.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA " + domainSchema + " TO " + role);
            sql.execute("GRANT USAGE ON ALL SEQUENCES IN SCHEMA " + domainSchema + " TO " + role);
        }
    }

    @Override
    public void close() throws SQLException {
        try {
            if (runtime != null) {
                runtime.close();
            }
            if (schemasCreated) {
                try (Connection connection = owner.getConnection(); Statement sql = connection.createStatement()) {
                    sql.execute("DROP SCHEMA " + domainSchema + ", " + bulkSchema + " CASCADE");
                    schemasCreated = false;
                }
            }
        } finally {
            owner.close();
        }
    }
}
