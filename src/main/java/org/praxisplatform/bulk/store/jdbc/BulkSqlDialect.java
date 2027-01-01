package org.praxisplatform.bulk.store.jdbc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Matcher;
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
    private static final Pattern H2_SCHEMA_HINT = Pattern.compile(";SCHEMA=([^;&?#]+)", Pattern.CASE_INSENSITIVE);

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

    /**
     * Infers the SQL vendor strictly from a configured JDBC URL without opening any connection,
     * including wrapper JDBC URLs such as {@code jdbc:tc:postgresql:...},
     * {@code jdbc:p6spy:postgresql:...}, and {@code jdbc:p6spy:h2:...}.
     *
     * @param jdbcUrl JDBC URL (nullable)
     * @return inferred {@link Vendor}, or {@link Vendor#GENERIC} when blank or unrecognized
     */
    public static Vendor inferVendorFromUrl(String jdbcUrl) {
        if (jdbcUrl == null || jdbcUrl.isBlank()) {
            return Vendor.GENERIC;
        }
        String normalized = jdbcUrl.trim().toLowerCase(Locale.ROOT);
        if (!normalized.startsWith("jdbc:")) {
            return Vendor.GENERIC;
        }
        if (normalized.contains(":postgresql:")) {
            return Vendor.POSTGRESQL;
        }
        if (normalized.contains(":h2:")) {
            return Vendor.H2;
        }
        return Vendor.GENERIC;
    }

    /**
     * Builds a {@link BulkSqlDialect} from a JDBC URL and optional schema without opening any
     * database connection.
     *
     * @param jdbcUrl JDBC URL (nullable)
     * @param schema optional schema name
     * @return resolved dialect
     */
    public static BulkSqlDialect fromUrl(String jdbcUrl, String schema) {
        return resolve(null, jdbcUrl, schema);
    }

    /**
     * Resolves a {@link BulkSqlDialect} from an optional explicit vendor override, falling back
     * to URL-based inference without opening any JDBC connection.
     *
     * @param explicitVendor optional explicit vendor override (may be {@code null})
     * @param jdbcUrl JDBC URL used for inference when {@code explicitVendor} is {@code null}
     * @param schema optional schema name
     * @return resolved dialect
     */
    public static BulkSqlDialect resolve(Vendor explicitVendor, String jdbcUrl, String schema) {
        Vendor vendor = explicitVendor != null ? explicitVendor : inferVendorFromUrl(jdbcUrl);
        String effectiveSchema = schema;
        if (vendor == Vendor.H2 && explicitVendor == null && extractH2SchemaHint(jdbcUrl) == null) {
            effectiveSchema = null;
        }
        return new BulkSqlDialect(vendor, effectiveSchema);
    }

    /**
     * Extracts the schema specified via an H2 {@code ;SCHEMA=...} JDBC URL parameter, if present.
     *
     * @param jdbcUrl JDBC URL (nullable)
     * @return trimmed schema name, or {@code null} when absent or blank
     */
    public static String extractH2SchemaHint(String jdbcUrl) {
        if (jdbcUrl == null || jdbcUrl.isBlank()) {
            return null;
        }
        Matcher matcher = H2_SCHEMA_HINT.matcher(jdbcUrl);
        if (!matcher.find()) {
            return null;
        }
        String raw = matcher.group(1);
        return (raw == null || raw.isBlank()) ? null : raw.trim();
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
