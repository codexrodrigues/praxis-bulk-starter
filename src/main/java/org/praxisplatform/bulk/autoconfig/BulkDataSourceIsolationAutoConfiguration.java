package org.praxisplatform.bulk.autoconfig;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.praxisplatform.bulk.store.jdbc.BulkSqlDialect;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.core.env.Environment;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.util.StringUtils;

/**
 * Zero-boilerplate isolated {@link DataSource} auto-configuration for {@code praxis-bulk-starter},
 * activated exclusively when {@code praxis.bulk.datasource.url} is configured (and not disabled via
 * {@code praxis.bulk.datasource.isolation.enabled=false}). Mirrors {@code ConfigDataSourceIsolationAutoConfiguration}
 * while keeping {@code spring.datasource.*} and {@code @Primary} host beans intact.
 */
@AutoConfiguration(
        afterName = {
                "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration",
                "org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration",
                "org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration",
                "org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration"
        },
        beforeName = {
                "org.praxisplatform.bulk.autoconfig.PraxisBulkAutoConfiguration"
        }
)
@ConditionalOnClass({DataSource.class, HikariDataSource.class, JdbcTemplate.class})
@Conditional(BulkDataSourceIsolationAutoConfiguration.IsolationCondition.class)
@EnableConfigurationProperties(PraxisBulkProperties.class)
public class BulkDataSourceIsolationAutoConfiguration {

    @Bean
    static BeanFactoryPostProcessor bulkDataSourcePrimaryFallbackPostProcessor() {
        return BulkDataSourceIsolationAutoConfiguration::ensureNonBulkPrimaryWhenNeeded;
    }

    @Bean(name = "bulkDataSource", destroyMethod = "close")
    @ConditionalOnMissingBean(name = "bulkDataSource")
    public HikariDataSource bulkDataSource(
            PraxisBulkProperties rootProperties,
            Environment environment
    ) {
        PraxisBulkProperties.DataSourceProperties props = rootProperties.getDatasource();
        String url = requireNonBlank(props.getUrl(), "praxis.bulk.datasource.url");
        if (props.isRequirePostgresql()
                && !url.toLowerCase(Locale.ROOT).startsWith("jdbc:postgresql:")) {
            throw new IllegalStateException(
                    "praxis.bulk.datasource.url must point to PostgreSQL when require-postgresql=true.");
        }
        if (props.isFailIfMatchesPrimary()) {
            verifyDistinctFromPrimary(props, rootProperties, environment, url);
        }

        HikariConfig hikari = new HikariConfig();
        hikari.setPoolName(StringUtils.hasText(props.getPoolName()) ? props.getPoolName() : "praxis-bulk");
        hikari.setJdbcUrl(url);
        if (StringUtils.hasText(props.getUsername())) {
            hikari.setUsername(props.getUsername());
        }
        if (props.getPassword() != null) {
            hikari.setPassword(props.getPassword());
        }
        if (StringUtils.hasText(props.getDriverClassName())) {
            hikari.setDriverClassName(props.getDriverClassName());
        }
        String effectiveSchema = StringUtils.hasText(props.getSchema())
                ? props.getSchema()
                : rootProperties.getSchema();
        if (StringUtils.hasText(effectiveSchema)
                && (BulkSqlDialect.inferVendorFromUrl(url) != BulkSqlDialect.Vendor.H2
                || extractSchemaHint(url) != null)) {
            hikari.setSchema(effectiveSchema.trim());
        }
        hikari.setMaximumPoolSize(Math.max(1, props.getMaximumPoolSize()));
        hikari.setMinimumIdle(Math.max(0, Math.min(props.getMinimumIdle(), hikari.getMaximumPoolSize())));
        hikari.setConnectionTimeout(Math.max(250L, props.getConnectionTimeoutMs()));
        hikari.setValidationTimeout(Math.max(250L, props.getValidationTimeoutMs()));
        return new HikariDataSource(hikari);
    }

    @Bean(name = "bulkJdbcTemplate")
    @ConditionalOnMissingBean(name = "bulkJdbcTemplate")
    public JdbcTemplate bulkJdbcTemplate(@Qualifier("bulkDataSource") DataSource bulkDataSource) {
        return new JdbcTemplate(bulkDataSource);
    }

    @Bean(name = "bulkNamedParameterJdbcTemplate")
    @ConditionalOnMissingBean(name = "bulkNamedParameterJdbcTemplate")
    public NamedParameterJdbcTemplate bulkNamedParameterJdbcTemplate(
            @Qualifier("bulkJdbcTemplate") JdbcTemplate bulkJdbcTemplate
    ) {
        return new NamedParameterJdbcTemplate(bulkJdbcTemplate);
    }

    @Bean(name = "bulkTransactionManager")
    @ConditionalOnMissingBean(name = "bulkTransactionManager")
    public PlatformTransactionManager bulkTransactionManager(
            @Qualifier("bulkDataSource") DataSource bulkDataSource
    ) {
        return new DataSourceTransactionManager(bulkDataSource);
    }

    static void ensureNonBulkPrimaryWhenNeeded(ConfigurableListableBeanFactory beanFactory)
            throws BeansException {
        markNonBulkPrimary(beanFactory, DataSource.class, "dataSource", "bulkDataSource");
        markNonBulkPrimary(beanFactory, JdbcTemplate.class, "jdbcTemplate", "bulkJdbcTemplate");
        markNonBulkPrimary(
                beanFactory,
                NamedParameterJdbcTemplate.class,
                "namedParameterJdbcTemplate",
                "bulkNamedParameterJdbcTemplate"
        );
        markNonBulkPrimary(
                beanFactory,
                PlatformTransactionManager.class,
                "transactionManager",
                "bulkTransactionManager"
        );
    }

    private static final Set<String> INFRASTRUCTURE_BEAN_NAMES = Set.of(
            "configDataSource",
            "configJdbcTemplate",
            "configNamedParameterJdbcTemplate",
            "configTransactionManager"
    );
    private static final Pattern PG_SCHEMA_HINT =
            Pattern.compile("(?:^|[?&])currentSchema=([^&;#]+)", Pattern.CASE_INSENSITIVE);
    private static final Pattern H2_SCHEMA_HINT =
            Pattern.compile(";SCHEMA=([^;&?#]+)", Pattern.CASE_INSENSITIVE);

    private static void markNonBulkPrimary(
            ConfigurableListableBeanFactory beanFactory,
            Class<?> beanType,
            String preferredPrimaryName,
            String bulkBeanName
    ) {
        String[] names = beanFactory.getBeanNamesForType(beanType, true, false);
        if (names.length < 2) {
            return;
        }
        boolean hasPrimary = false;
        String preferredCandidate = null;
        String regularCandidate = null;
        String infrastructureCandidate = null;
        int nonBulkCount = 0;
        for (String name : names) {
            if (!beanFactory.containsBeanDefinition(name)) {
                continue;
            }
            BeanDefinition bd = beanFactory.getBeanDefinition(name);
            if (bd.isPrimary()) {
                hasPrimary = true;
            }
            if (!bulkBeanName.equals(name)) {
                nonBulkCount++;
                if (INFRASTRUCTURE_BEAN_NAMES.contains(name)) {
                    if (infrastructureCandidate == null) {
                        infrastructureCandidate = name;
                    }
                } else if (preferredPrimaryName.equals(name)) {
                    preferredCandidate = name;
                } else if (regularCandidate == null) {
                    regularCandidate = name;
                }
            }
        }
        String chosen = preferredCandidate != null
                ? preferredCandidate
                : (regularCandidate != null ? regularCandidate : infrastructureCandidate);
        if (!hasPrimary && nonBulkCount > 0 && chosen != null) {
            beanFactory.getBeanDefinition(chosen).setPrimary(true);
        }
    }

    static void verifyDistinctFromPrimary(
            PraxisBulkProperties.DataSourceProperties props,
            PraxisBulkProperties rootProperties,
            Environment environment,
            String bulkUrl
    ) {
        String primaryUrl = environment.getProperty("spring.datasource.url");
        if (!StringUtils.hasText(primaryUrl)) {
            return;
        }
        String primaryUser = trimToNull(environment.getProperty("spring.datasource.username"));
        String bulkUser = trimToNull(props.getUsername());
        String primarySchema = trimToNull(environment.getProperty("spring.jpa.properties.hibernate.default_schema"));
        if (primarySchema == null) {
            primarySchema = extractSchemaHint(primaryUrl);
        }
        String bulkSchema = trimToNull(
                StringUtils.hasText(props.getSchema()) ? props.getSchema() : rootProperties.getSchema());
        if (bulkSchema == null) {
            bulkSchema = extractSchemaHint(bulkUrl);
        }

        if (normalizeTarget(primaryUrl.trim()).equals(normalizeTarget(bulkUrl.trim()))
                && Objects.equals(primaryUser, bulkUser)
                && Objects.equals(normalizeSchema(primarySchema), normalizeSchema(bulkSchema))) {
            throw new IllegalStateException(
                    "praxis.bulk.datasource must target an isolated database, schema, or role distinct from spring.datasource.");
        }
    }

    static String extractSchemaHint(String jdbcUrl) {
        if (!StringUtils.hasText(jdbcUrl)) {
            return null;
        }
        Matcher pg = PG_SCHEMA_HINT.matcher(jdbcUrl);
        if (pg.find()) {
            String raw = trimToNull(pg.group(1));
            if (raw == null) {
                return null;
            }
            String decoded = raw;
            try {
                decoded = trimToNull(URLDecoder.decode(raw, StandardCharsets.UTF_8));
            } catch (IllegalArgumentException ignored) {
                // Keep raw value when query parameter contains malformed percent escapes.
            }
            if (decoded == null) {
                return null;
            }
            int comma = decoded.indexOf(',');
            return comma >= 0 ? trimToNull(decoded.substring(0, comma)) : decoded;
        }
        Matcher h2 = H2_SCHEMA_HINT.matcher(jdbcUrl);
        if (h2.find()) {
            return trimToNull(h2.group(1));
        }
        return null;
    }

    private static String normalizeSchema(String schema) {
        String trimmed = trimToNull(schema);
        return trimmed == null ? null : trimmed.toLowerCase(Locale.ROOT);
    }

    static String normalizeTarget(String jdbcUrl) {
        if (!jdbcUrl.startsWith("jdbc:")) {
            return jdbcUrl.toLowerCase(Locale.ROOT);
        }
        String stripped = jdbcUrl.substring("jdbc:".length());
        try {
            URI uri = URI.create(stripped);
            if (uri.getScheme() != null && uri.getHost() != null) {
                int port = uri.getPort();
                String portPart = port > 0 ? ":" + port : "";
                String path = uri.getPath() == null ? "" : uri.getPath();
                return (uri.getScheme() + "://" + uri.getHost() + portPart + path).toLowerCase(Locale.ROOT);
            }
        } catch (IllegalArgumentException ignored) {
            // Subprotocols such as jdbc:h2:mem:db are not RFC-2396 hierarchical URIs.
        }
        int queryIdx = jdbcUrl.indexOf(';');
        if (queryIdx < 0) {
            queryIdx = jdbcUrl.indexOf('?');
        }
        String base = queryIdx >= 0 ? jdbcUrl.substring(0, queryIdx) : jdbcUrl;
        return base.trim().toLowerCase(Locale.ROOT);
    }

    private static String requireNonBlank(String value, String propertyName) {
        if (!StringUtils.hasText(value)) {
            throw new IllegalStateException(propertyName + " must not be blank.");
        }
        return value.trim();
    }

    private static String trimToNull(String value) {
        return StringUtils.hasText(value) ? value.trim() : null;
    }

    static final class IsolationCondition implements Condition {
        @Override
        public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
            Environment env = context.getEnvironment();
            boolean bulkEnabled = env.getProperty("praxis.bulk.enabled", Boolean.class, true);
            boolean isolationEnabled =
                    env.getProperty("praxis.bulk.datasource.isolation.enabled", Boolean.class, true);
            return bulkEnabled
                    && isolationEnabled
                    && StringUtils.hasText(env.getProperty("praxis.bulk.datasource.url"));
        }
    }
}
