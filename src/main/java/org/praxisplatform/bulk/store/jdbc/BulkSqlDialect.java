package org.praxisplatform.bulk.store.jdbc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Minimal ANSI/vendor SQL helper providing validated schema qualification and vendor detection.
 */
public final class BulkSqlDialect {

    private static final Logger log = LoggerFactory.getLogger(BulkSqlDialect.class);

    public enum Vendor {
        POSTGRESQL,
        H2,
        GENERIC
    }

    private static final Pattern SAFE_IDENTIFIER = Pattern.compile("^[a-zA-Z_][a-zA-Z0-9_]*$");

    private final Vendor vendor;
    private final String schema;

    public BulkSqlDialect(Vendor vendor, String schema) {
        this.vendor = Objects.requireNonNull(vendor, "vendor is required");
        if (schema == null || schema.isBlank()) {
            this.schema = null;
        } else {
            String trimmed = schema.trim();
            if (!SAFE_IDENTIFIER.matcher(trimmed).matches()) {
                throw new IllegalArgumentException(
                        "Invalid bulk schema identifier (expected ^[a-zA-Z_][a-zA-Z0-9_]*$): " + trimmed);
            }
            this.schema = trimmed;
        }
    }

    public static BulkSqlDialect detect(DataSource dataSource, String schema) {
        Objects.requireNonNull(dataSource, "dataSource is required");
        Vendor detected = Vendor.GENERIC;
        try (Connection conn = dataSource.getConnection()) {
            String product = conn.getMetaData().getDatabaseProductName();
            if (product != null) {
                String lower = product.toLowerCase(Locale.ROOT);
                if (lower.contains("postgres")) {
                    detected = Vendor.POSTGRESQL;
                } else if (lower.contains("h2")) {
                    detected = Vendor.H2;
                }
            }
        } catch (SQLException ex) {
            log.warn(
                    "Unable to detect database vendor for bulk DataSource; falling back to GENERIC SQL dialect (FOR UPDATE SKIP LOCKED disabled): {}",
                    ex.getMessage());
        }
        return new BulkSqlDialect(detected, schema);
    }

    public Vendor vendor() { return vendor; }
    public String schema() { return schema; }

    public String table(String baseTableName) {
        if (!SAFE_IDENTIFIER.matcher(baseTableName).matches()) {
            throw new IllegalArgumentException("Invalid table name: " + baseTableName);
        }
        return schema == null ? baseTableName : schema + "." + baseTableName;
    }

    public String limitOffsetZeroClause(String limitParam) {
        return "LIMIT :" + limitParam;
    }

    public String forUpdateClause() {
        return "FOR UPDATE";
    }

    public String forUpdateSkipLockedClause() {
        return vendor == Vendor.POSTGRESQL ? "FOR UPDATE SKIP LOCKED" : "";
    }
}
