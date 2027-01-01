package org.praxisplatform.bulk.autoconfig;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import org.praxisplatform.bulk.engine.BulkMessageResolver;
import org.praxisplatform.bulk.store.jdbc.BulkSqlDialect;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration properties for {@code praxis-bulk-starter}, following {@code praxis-config-starter}
 * conventions for optional isolated DataSource and explicit Flyway migration opt-in.
 */
@ConfigurationProperties(prefix = "praxis.bulk")
public class PraxisBulkProperties {

    public enum StoreMode {
        JDBC,
        MEMORY
    }

    private boolean enabled = true;
    private StoreMode store = StoreMode.JDBC;
    private BulkSqlDialect.Vendor dialect;
    private String schema = "";
    private int defaultMaxTargets = 200;
    private int atomicMaxTargets = 50;
    private int defaultPageSize = 50;
    private int maxPageSize = 200;
    private int maxRequestBytes = 131_072;
    private Duration proposalTtl = Duration.ofMinutes(10);
    private Duration fourEyesProposalTtl = Duration.ofHours(24);
    private Duration unitDeadline = Duration.ofSeconds(5);
    private Duration executionLeaseDuration = Duration.ofMinutes(5);
    private Duration proposalRetention = Duration.ofHours(24);
    private Duration executionRetention = Duration.ofDays(30);
    private Duration reconciliationRetention = Duration.ofDays(90);
    private int maxConcurrentPerTenant = 4;
    private int maxConcurrentGlobal = 12;
    private int maintenanceBatchSize = 500;
    private String instanceId = "";
    private boolean trustTenantHeaders = false;
    private Map<String, OperationOverride> operations = new LinkedHashMap<>();
    private FlywayProperties flyway = new FlywayProperties();
    private DataSourceProperties datasource = new DataSourceProperties();
    private MaintenanceProperties maintenance = new MaintenanceProperties();
    private I18nProperties i18n = new I18nProperties();
    private AutoBindingProperties autoBinding = new AutoBindingProperties();

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }

    public StoreMode getStore() { return store; }
    public void setStore(StoreMode store) { this.store = store == null ? StoreMode.JDBC : store; }

    public BulkSqlDialect.Vendor getDialect() { return dialect; }
    public void setDialect(BulkSqlDialect.Vendor dialect) { this.dialect = dialect; }

    public String getSchema() { return schema; }
    public void setSchema(String schema) { this.schema = schema == null ? "" : schema.trim(); }

    public int getDefaultMaxTargets() { return defaultMaxTargets; }
    public void setDefaultMaxTargets(int defaultMaxTargets) {
        if (defaultMaxTargets < 1) {
            throw new IllegalArgumentException("praxis.bulk.default-max-targets must be >= 1");
        }
        this.defaultMaxTargets = defaultMaxTargets;
    }

    public int getAtomicMaxTargets() { return atomicMaxTargets; }
    public void setAtomicMaxTargets(int atomicMaxTargets) {
        if (atomicMaxTargets < 1) {
            throw new IllegalArgumentException("praxis.bulk.atomic-max-targets must be >= 1");
        }
        this.atomicMaxTargets = atomicMaxTargets;
    }

    public int getDefaultPageSize() { return defaultPageSize; }
    public void setDefaultPageSize(int defaultPageSize) {
        if (defaultPageSize < 1) {
            throw new IllegalArgumentException("praxis.bulk.default-page-size must be >= 1");
        }
        this.defaultPageSize = defaultPageSize;
    }

    public int getMaxPageSize() { return maxPageSize; }
    public void setMaxPageSize(int maxPageSize) {
        if (maxPageSize < 1) {
            throw new IllegalArgumentException("praxis.bulk.max-page-size must be >= 1");
        }
        this.maxPageSize = maxPageSize;
    }

    public int getMaxRequestBytes() { return maxRequestBytes; }
    public void setMaxRequestBytes(int maxRequestBytes) {
        if (maxRequestBytes < 1024) {
            throw new IllegalArgumentException("praxis.bulk.max-request-bytes must be >= 1024");
        }
        this.maxRequestBytes = maxRequestBytes;
    }

    public Duration getProposalTtl() { return proposalTtl; }
    public void setProposalTtl(Duration proposalTtl) {
        if (proposalTtl == null || proposalTtl.compareTo(Duration.ofMillis(1)) < 0) {
            throw new IllegalArgumentException("praxis.bulk.proposal-ttl must be >= 1ms");
        }
        this.proposalTtl = proposalTtl;
    }

    public Duration getFourEyesProposalTtl() { return fourEyesProposalTtl; }
    public void setFourEyesProposalTtl(Duration fourEyesProposalTtl) {
        if (fourEyesProposalTtl == null || fourEyesProposalTtl.compareTo(Duration.ofMillis(1)) < 0) {
            throw new IllegalArgumentException("praxis.bulk.four-eyes-proposal-ttl must be >= 1ms");
        }
        this.fourEyesProposalTtl = fourEyesProposalTtl;
    }

    public Duration getUnitDeadline() { return unitDeadline; }
    public void setUnitDeadline(Duration unitDeadline) {
        if (unitDeadline == null || unitDeadline.compareTo(Duration.ZERO) <= 0) {
            throw new IllegalArgumentException("praxis.bulk.unit-deadline must be > 0");
        }
        this.unitDeadline = unitDeadline;
    }

    public Duration getExecutionLeaseDuration() { return executionLeaseDuration; }
    public void setExecutionLeaseDuration(Duration executionLeaseDuration) {
        if (executionLeaseDuration == null || executionLeaseDuration.compareTo(Duration.ZERO) <= 0) {
            throw new IllegalArgumentException("praxis.bulk.execution-lease-duration must be > 0");
        }
        this.executionLeaseDuration = executionLeaseDuration;
    }

    public Duration getProposalRetention() { return proposalRetention; }
    public void setProposalRetention(Duration proposalRetention) {
        if (proposalRetention == null || proposalRetention.isNegative()) {
            throw new IllegalArgumentException("praxis.bulk.proposal-retention must not be negative");
        }
        this.proposalRetention = proposalRetention;
    }

    public Duration getExecutionRetention() { return executionRetention; }
    public void setExecutionRetention(Duration executionRetention) {
        if (executionRetention == null || executionRetention.isNegative()) {
            throw new IllegalArgumentException("praxis.bulk.execution-retention must not be negative");
        }
        this.executionRetention = executionRetention;
    }

    public Duration getReconciliationRetention() { return reconciliationRetention; }
    public void setReconciliationRetention(Duration reconciliationRetention) {
        if (reconciliationRetention == null || reconciliationRetention.isNegative()) {
            throw new IllegalArgumentException("praxis.bulk.reconciliation-retention must not be negative");
        }
        this.reconciliationRetention = reconciliationRetention;
    }

    public int getMaxConcurrentPerTenant() { return maxConcurrentPerTenant; }
    public void setMaxConcurrentPerTenant(int maxConcurrentPerTenant) {
        if (maxConcurrentPerTenant < 0) {
            throw new IllegalArgumentException("praxis.bulk.max-concurrent-per-tenant must be >= 0");
        }
        this.maxConcurrentPerTenant = maxConcurrentPerTenant;
    }

    public int getMaxConcurrentGlobal() { return maxConcurrentGlobal; }
    public void setMaxConcurrentGlobal(int maxConcurrentGlobal) {
        if (maxConcurrentGlobal < 0) {
            throw new IllegalArgumentException("praxis.bulk.max-concurrent-global must be >= 0");
        }
        this.maxConcurrentGlobal = maxConcurrentGlobal;
    }

    public int getMaintenanceBatchSize() { return maintenanceBatchSize; }
    public void setMaintenanceBatchSize(int maintenanceBatchSize) {
        if (maintenanceBatchSize < 1) {
            throw new IllegalArgumentException("praxis.bulk.maintenance-batch-size must be >= 1");
        }
        this.maintenanceBatchSize = maintenanceBatchSize;
    }

    public String getInstanceId() { return instanceId; }
    public void setInstanceId(String instanceId) {
        String trimmed = instanceId == null ? "" : instanceId.trim();
        if (trimmed.length() > 128) {
            throw new IllegalArgumentException("praxis.bulk.instance-id must not exceed 128 characters");
        }
        this.instanceId = trimmed;
    }

    public boolean isTrustTenantHeaders() { return trustTenantHeaders; }
    public void setTrustTenantHeaders(boolean trustTenantHeaders) { this.trustTenantHeaders = trustTenantHeaders; }

    public Map<String, OperationOverride> getOperations() { return operations; }
    public void setOperations(Map<String, OperationOverride> operations) {
        this.operations = operations == null ? new LinkedHashMap<>() : operations;
    }

    public FlywayProperties getFlyway() { return flyway; }
    public void setFlyway(FlywayProperties flyway) { this.flyway = flyway == null ? new FlywayProperties() : flyway; }

    public DataSourceProperties getDatasource() { return datasource; }
    public void setDatasource(DataSourceProperties datasource) {
        this.datasource = datasource == null ? new DataSourceProperties() : datasource;
    }

    public MaintenanceProperties getMaintenance() { return maintenance; }
    public void setMaintenance(MaintenanceProperties maintenance) {
        this.maintenance = maintenance == null ? new MaintenanceProperties() : maintenance;
    }

    public I18nProperties getI18n() { return i18n; }
    public void setI18n(I18nProperties i18n) {
        this.i18n = i18n == null ? new I18nProperties() : i18n;
    }

    public AutoBindingProperties getAutoBinding() { return autoBinding; }
    public void setAutoBinding(AutoBindingProperties autoBinding) {
        this.autoBinding = autoBinding == null ? new AutoBindingProperties() : autoBinding;
    }

    public static class I18nProperties {
        private Locale defaultLocale = Locale.ENGLISH;
        private BulkMessageResolver.LocaleMode localeMode = BulkMessageResolver.LocaleMode.REQUEST;

        public Locale getDefaultLocale() { return defaultLocale; }
        public void setDefaultLocale(Locale defaultLocale) {
            this.defaultLocale = defaultLocale == null ? Locale.ENGLISH : defaultLocale;
        }

        public BulkMessageResolver.LocaleMode getLocaleMode() { return localeMode; }
        public void setLocaleMode(BulkMessageResolver.LocaleMode localeMode) {
            this.localeMode = localeMode == null ? BulkMessageResolver.LocaleMode.REQUEST : localeMode;
        }
    }

    public static class AutoBindingProperties {
        private boolean enabled = true;

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
    }

    public static class MaintenanceProperties {
        private boolean scheduleEnabled = false;
        private Duration fixedDelay = Duration.ofMinutes(5);

        public boolean isScheduleEnabled() { return scheduleEnabled; }
        public void setScheduleEnabled(boolean scheduleEnabled) { this.scheduleEnabled = scheduleEnabled; }

        public Duration getFixedDelay() { return fixedDelay; }
        public void setFixedDelay(Duration fixedDelay) {
            this.fixedDelay = (fixedDelay == null || fixedDelay.isNegative() || fixedDelay.isZero())
                    ? Duration.ofMinutes(5)
                    : fixedDelay;
        }
    }

    public static class OperationOverride {
        private Boolean enabled;
        private Integer maxTargets;
        private Integer maxRequestBytes;
        private Duration proposalTtl;
        private Duration fourEyesProposalTtl;
        private Duration unitDeadline;

        public Boolean getEnabled() { return enabled; }
        public void setEnabled(Boolean enabled) { this.enabled = enabled; }
        public Integer getMaxTargets() { return maxTargets; }
        public void setMaxTargets(Integer maxTargets) {
            if (maxTargets != null && maxTargets < 1) {
                throw new IllegalArgumentException("praxis.bulk.operations.*.max-targets must be >= 1");
            }
            this.maxTargets = maxTargets;
        }
        public Integer getMaxRequestBytes() { return maxRequestBytes; }
        public void setMaxRequestBytes(Integer maxRequestBytes) {
            if (maxRequestBytes != null && maxRequestBytes < 1024) {
                throw new IllegalArgumentException("praxis.bulk.operations.*.max-request-bytes must be >= 1024");
            }
            this.maxRequestBytes = maxRequestBytes;
        }
        public Duration getProposalTtl() { return proposalTtl; }
        public void setProposalTtl(Duration proposalTtl) {
            if (proposalTtl != null && proposalTtl.compareTo(Duration.ofMillis(1)) < 0) {
                throw new IllegalArgumentException("praxis.bulk.operations.*.proposal-ttl must be >= 1ms");
            }
            this.proposalTtl = proposalTtl;
        }
        public Duration getFourEyesProposalTtl() { return fourEyesProposalTtl; }
        public void setFourEyesProposalTtl(Duration fourEyesProposalTtl) {
            if (fourEyesProposalTtl != null && fourEyesProposalTtl.compareTo(Duration.ofMillis(1)) < 0) {
                throw new IllegalArgumentException("praxis.bulk.operations.*.four-eyes-proposal-ttl must be >= 1ms");
            }
            this.fourEyesProposalTtl = fourEyesProposalTtl;
        }
        public Duration getUnitDeadline() { return unitDeadline; }
        public void setUnitDeadline(Duration unitDeadline) {
            if (unitDeadline != null && unitDeadline.compareTo(Duration.ZERO) <= 0) {
                throw new IllegalArgumentException("praxis.bulk.operations.*.unit-deadline must be > 0");
            }
            this.unitDeadline = unitDeadline;
        }
    }

    public static class FlywayProperties {
        private boolean enabled = false;
        private boolean cleanDisabled = true;

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public boolean isCleanDisabled() { return cleanDisabled; }
        public void setCleanDisabled(boolean cleanDisabled) { this.cleanDisabled = cleanDisabled; }
    }

    public static class DataSourceProperties {
        private String url = "";
        private String username = "";
        private String password;
        private String driverClassName = "";
        private String schema = "";
        private String poolName = "praxis-bulk";
        private int maximumPoolSize = 10;
        private int minimumIdle = 0;
        private long connectionTimeoutMs = 10_000L;
        private long validationTimeoutMs = 5_000L;
        private boolean requirePostgresql = false;
        private boolean failIfMatchesPrimary = true;

        public String getUrl() { return url; }
        public void setUrl(String url) { this.url = url == null ? "" : url.trim(); }
        public String getUsername() { return username; }
        public void setUsername(String username) { this.username = username == null ? "" : username.trim(); }
        public String getPassword() { return password; }
        public void setPassword(String password) { this.password = password; }
        public String getDriverClassName() { return driverClassName; }
        public void setDriverClassName(String driverClassName) { this.driverClassName = driverClassName == null ? "" : driverClassName.trim(); }
        public String getSchema() { return schema; }
        public void setSchema(String schema) { this.schema = schema == null ? "" : schema.trim(); }
        public String getPoolName() { return poolName; }
        public void setPoolName(String poolName) { this.poolName = poolName == null ? "" : poolName.trim(); }
        public int getMaximumPoolSize() { return maximumPoolSize; }
        public void setMaximumPoolSize(int maximumPoolSize) { this.maximumPoolSize = maximumPoolSize; }
        public int getMinimumIdle() { return minimumIdle; }
        public void setMinimumIdle(int minimumIdle) { this.minimumIdle = minimumIdle; }
        public long getConnectionTimeoutMs() { return connectionTimeoutMs; }
        public void setConnectionTimeoutMs(long connectionTimeoutMs) { this.connectionTimeoutMs = connectionTimeoutMs; }
        public long getValidationTimeoutMs() { return validationTimeoutMs; }
        public void setValidationTimeoutMs(long validationTimeoutMs) { this.validationTimeoutMs = validationTimeoutMs; }
        public boolean isRequirePostgresql() { return requirePostgresql; }
        public void setRequirePostgresql(boolean requirePostgresql) { this.requirePostgresql = requirePostgresql; }
        public boolean isFailIfMatchesPrimary() { return failIfMatchesPrimary; }
        public void setFailIfMatchesPrimary(boolean failIfMatchesPrimary) { this.failIfMatchesPrimary = failIfMatchesPrimary; }
    }
}
