package org.praxisplatform.bulk.autoconfig;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.Collections;
import java.util.HexFormat;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.praxisplatform.bulk.api.BulkExecutionException;
import org.praxisplatform.bulk.api.BulkOperationEngine;
import org.praxisplatform.bulk.engine.AutoDiscoveredBulkResourceBindingResolver;
import org.praxisplatform.bulk.engine.BulkMaintenanceService;
import org.praxisplatform.bulk.engine.BulkMessageResolver;
import org.praxisplatform.bulk.engine.BulkMetricsRecorder;
import org.praxisplatform.bulk.engine.CompositeBulkResourceBindingResolver;
import org.praxisplatform.bulk.engine.DefaultBulkCapabilityContractProvider;
import org.praxisplatform.bulk.engine.DefaultBulkDiagnosticTranslator;
import org.praxisplatform.bulk.engine.DefaultBulkIntentRedactor;
import org.praxisplatform.bulk.engine.DefaultBulkOperationEngine;
import org.praxisplatform.bulk.engine.SpringSyncBulkExecutor;
import org.praxisplatform.bulk.spi.BulkAuthorizationGuard;
import org.praxisplatform.bulk.spi.BulkBindingContributionContext;
import org.praxisplatform.bulk.spi.BulkDiagnosticTranslator;
import org.praxisplatform.bulk.spi.BulkDomainExceptionTranslator;
import org.praxisplatform.bulk.spi.BulkExecutionStore;
import org.praxisplatform.bulk.spi.BulkExecutor;
import org.praxisplatform.bulk.spi.BulkIntentRedactor;
import org.praxisplatform.bulk.spi.BulkProposalStore;
import org.praxisplatform.bulk.spi.BulkResourceBinding;
import org.praxisplatform.bulk.spi.BulkResourceBindingContributor;
import org.praxisplatform.bulk.spi.BulkResourceBindingResolver;
import org.praxisplatform.bulk.spi.BulkTenantScopeResolver;
import org.praxisplatform.bulk.store.jdbc.BulkSqlDialect;
import org.praxisplatform.bulk.store.jdbc.JdbcBulkStore;
import org.praxisplatform.bulk.store.memory.InMemoryBulkStore;
import org.praxisplatform.bulk.web.BulkExceptionHandler;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.bulk.BulkCapabilityContractProvider;
import org.praxisplatform.uischema.bulk.BulkCommandEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkConfirmationRequest;
import org.praxisplatform.uischema.bulk.BulkCreateEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkExecution;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkExecutionStatus;
import org.praxisplatform.uischema.bulk.BulkItemEvaluationRequest;
import org.praxisplatform.uischema.bulk.BulkItemResult;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposal;
import org.praxisplatform.uischema.bulk.BulkProposalItemResult;
import org.praxisplatform.uischema.bulk.BulkProposalStatus;
import org.praxisplatform.uischema.bulk.BulkResourceOperationBindings;
import org.praxisplatform.uischema.bulk.BulkUniformEvaluationRequest;
import org.praxisplatform.uischema.capability.CanonicalCapabilityResolver;
import org.praxisplatform.uischema.concurrency.ResourceVersionEtagService;
import org.praxisplatform.uischema.concurrency.ResourceVersionScopeProvider;
import org.praxisplatform.uischema.dto.CursorPage;
import org.praxisplatform.uischema.openapi.CanonicalOperationResolver;
import org.praxisplatform.uischema.openapi.OpenApiDocumentService;
import org.praxisplatform.uischema.schema.SchemaReferenceResolver;
import jakarta.validation.Validator;
import java.util.ArrayList;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.LazyInitializationExcludeFilter;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.MessageSource;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.AbstractDriverBasedDataSource;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

/**
 * Spring Boot auto-configuration for {@code praxis-bulk-starter}.
 */
@AutoConfiguration(
        after = {DataSourceAutoConfiguration.class, BulkDataSourceIsolationAutoConfiguration.class},
        afterName = "org.praxisplatform.uischema.configuration.OpenApiUiSchemaAutoConfiguration"
)
@EnableConfigurationProperties(PraxisBulkProperties.class)
public class PraxisBulkAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(PraxisBulkAutoConfiguration.class);

    @Bean
    static LazyInitializationExcludeFilter praxisBulkLazyInitializationExcludeFilter() {
        return (beanName, beanDefinition, beanType) ->
                "bulkMaintenanceScheduler".equals(beanName)
                        || (beanType != null && BulkMaintenanceScheduler.class.isAssignableFrom(beanType))
                        || "bulkFlywayInitializer".equals(beanName)
                        || (beanType != null && BulkFlywayMigrationResult.class.isAssignableFrom(beanType));
    }

    @Bean
    @ConditionalOnMissingBean
    public BulkMessageResolver praxisBulkMessageResolver(
            ListableBeanFactory beanFactory,
            PraxisBulkProperties properties
    ) {
        MessageSource bulkMessageSource = (beanFactory.containsBean("praxisBulkMessageSource")
                && beanFactory.isTypeMatch("praxisBulkMessageSource", MessageSource.class))
                ? beanFactory.getBean("praxisBulkMessageSource", MessageSource.class)
                : BulkMessageResolver.createDefaultMessageSource();
        MessageSource hostOverride = null;
        if (beanFactory.containsBean("messageSource")
                && beanFactory.isTypeMatch("messageSource", MessageSource.class)) {
            MessageSource candidate = beanFactory.getBean("messageSource", MessageSource.class);
            if (candidate != bulkMessageSource) {
                hostOverride = candidate;
            }
        }
        return new BulkMessageResolver(
                bulkMessageSource,
                hostOverride,
                properties.getI18n().getDefaultLocale(),
                properties.getI18n().getLocaleMode());
    }

    @Bean
    @ConditionalOnMissingBean
    public BulkTenantScopeResolver bulkTenantScopeResolver(PraxisBulkProperties properties) {
        boolean securityPresent = ClassUtils.isPresent(
                "org.springframework.security.core.context.SecurityContextHolder",
                PraxisBulkAutoConfiguration.class.getClassLoader()
        );
        boolean webPresent = ClassUtils.isPresent(
                "org.springframework.web.context.request.RequestContextHolder",
                PraxisBulkAutoConfiguration.class.getClassLoader()
        );
        return new DefaultBulkTenantScopeResolver(
                securityPresent, webPresent, properties.isTrustTenantHeaders());
    }

    @Bean
    @ConditionalOnMissingBean
    public BulkAuthorizationGuard bulkAuthorizationGuard() {
        return new BulkAuthorizationGuard() {};
    }

    @Bean
    @Conditional(BulkEnabledCondition.class)
    @ConditionalOnMissingBean
    public BulkIntentRedactor bulkIntentRedactor(ObjectMapper mapper) {
        return new DefaultBulkIntentRedactor(mapper);
    }

    @Bean
    @ConditionalOnMissingBean
    public BulkDiagnosticTranslator bulkDiagnosticTranslator(
            BulkMessageResolver messageResolver,
            ObjectProvider<BulkDomainExceptionTranslator> domainTranslatorsProvider
    ) {
        return new DefaultBulkDiagnosticTranslator(
                messageResolver,
                domainTranslatorsProvider.orderedStream().toList());
    }

    @Bean
    @ConditionalOnMissingBean
    public BulkBindingContributionContext bulkBindingContributionContext(
            ListableBeanFactory beanFactory,
            ObjectProvider<ObjectMapper> objectMapperProvider,
            ObjectProvider<Validator> validatorProvider,
            ObjectProvider<ResourceVersionEtagService> etagServiceProvider,
            ObjectProvider<ResourceVersionScopeProvider> scopeProvider,
            ObjectProvider<CanonicalOperationResolver> operationResolverProvider,
            ObjectProvider<OpenApiDocumentService> openApiDocumentServiceProvider,
            ObjectProvider<BulkResourceOperationBindings> operationBindingsProvider
    ) {
        return new BulkBindingContributionContext(
                beanFactory,
                objectMapperProvider,
                validatorProvider,
                etagServiceProvider,
                scopeProvider,
                operationResolverProvider,
                openApiDocumentServiceProvider,
                operationBindingsProvider
        );
    }

    @Bean
    @ConditionalOnMissingBean
    public BulkResourceBindingResolver bulkResourceBindingResolver(
            ObjectProvider<BulkResourceBindingContributor> contributorsProvider,
            ObjectProvider<BulkResourceBinding<?, ?>> singleBindingsProvider,
            ObjectProvider<List<BulkResourceBinding<?, ?>>> explicitBindingsProvider,
            BulkBindingContributionContext contributionContext,
            PraxisBulkProperties properties
    ) {
        List<BulkResourceBindingContributor> contributors =
                contributorsProvider.orderedStream().toList();
        List<BulkResourceBinding<?, ?>> directBindings = new ArrayList<>();
        Set<BulkResourceBinding<?, ?>> seenInstances = Collections.newSetFromMap(new IdentityHashMap<>());
        singleBindingsProvider.orderedStream().forEach(binding -> {
            if (binding != null && seenInstances.add(binding)) {
                directBindings.add(binding);
            }
        });
        explicitBindingsProvider.orderedStream().forEach(list -> {
            if (list != null) {
                for (BulkResourceBinding<?, ?> binding : list) {
                    if (binding == null) {
                        throw new IllegalStateException(
                                "Direct BulkResourceBinding list must not contain null entries.");
                    }
                    if (seenInstances.add(binding)) {
                        directBindings.add(binding);
                    }
                }
            }
        });
        BulkResourceBindingResolver fallback = properties.getAutoBinding().isEnabled()
                ? new AutoDiscoveredBulkResourceBindingResolver(contributionContext)
                : null;
        return new CompositeBulkResourceBindingResolver(
                contributors, contributionContext, directBindings, fallback);
    }

    @Configuration(proxyBeanMethods = false)
    @Conditional(BulkEnabledCondition.class)
    @ConditionalOnProperty(prefix = "praxis.bulk", name = "store", havingValue = "memory")
    static class MemoryStoreConfiguration {
        @Bean
        @ConditionalOnMissingBean({BulkProposalStore.class, BulkExecutionStore.class})
        public InMemoryBulkStore inMemoryBulkStore(ObjectProvider<BulkMessageResolver> messageResolverProvider) {
            return new InMemoryBulkStore(messageResolverProvider.getIfAvailable(BulkMessageResolver::defaults));
        }
    }

    @Configuration(proxyBeanMethods = false)
    @Conditional(BulkEnabledCondition.class)
    @ConditionalOnBean(DataSource.class)
    @ConditionalOnProperty(prefix = "praxis.bulk", name = "store", havingValue = "jdbc", matchIfMissing = true)
    static class JdbcStoreConfiguration {

        @Bean
        @ConditionalOnClass(Flyway.class)
        @ConditionalOnProperty(prefix = "praxis.bulk.flyway", name = "enabled", havingValue = "true")
        public BulkFlywayMigrationResult bulkFlywayInitializer(
                ListableBeanFactory beanFactory,
                BulkSqlDialect dialect,
                PraxisBulkProperties properties
        ) {
            DataSource bulkDs = resolveBulkDataSource(beanFactory);
            String vendorDir = switch (dialect.vendor()) {
                case H2 -> "h2";
                case POSTGRESQL, GENERIC -> "postgresql";
            };
            var config = Flyway.configure()
                    .dataSource(bulkDs)
                    .locations("classpath:db/bulk/migration/" + vendorDir)
                    .table("praxis_bulk_flyway_history")
                    .baselineVersion("0")
                    .baselineOnMigrate(true)
                    .cleanDisabled(properties.getFlyway().isCleanDisabled());
            if (dialect.schema() != null) {
                config.schemas(dialect.schema()).defaultSchema(dialect.schema()).createSchemas(true);
            }
            var result = config.load().migrate();
            return new BulkFlywayMigrationResult(result.migrationsExecuted);
        }

        @Bean
        @ConditionalOnMissingBean
        public BulkSqlDialect bulkSqlDialect(
                ListableBeanFactory beanFactory,
                Environment environment,
                PraxisBulkProperties properties
        ) {
            String bulkUrl = properties.getDatasource().getUrl();
            boolean hasIsolatedBulkUrl = StringUtils.hasText(bulkUrl);
            String effectiveUrl = hasIsolatedBulkUrl
                    ? bulkUrl.trim()
                    : environment.getProperty("spring.datasource.url");
            if (!StringUtils.hasText(effectiveUrl)
                    && (properties.getDialect() == null || properties.getDialect() == BulkSqlDialect.Vendor.H2)) {
                effectiveUrl = extractConfiguredJdbcUrl(resolveBulkDataSource(beanFactory));
            }
            String effectiveSchema = resolveEffectiveSchema(properties, effectiveUrl, hasIsolatedBulkUrl);
            BulkSqlDialect dialect = BulkSqlDialect.resolve(properties.getDialect(), effectiveUrl, effectiveSchema);
            if (dialect.vendor() == BulkSqlDialect.Vendor.H2
                    && dialect.schema() != null
                    && BulkDataSourceIsolationAutoConfiguration.extractSchemaHint(effectiveUrl) == null) {
                log.debug(
                        "Ignoring configured bulk schema '{}' for H2 because the JDBC URL does not specify ';SCHEMA='.",
                        dialect.schema());
                return new BulkSqlDialect(BulkSqlDialect.Vendor.H2, null);
            }
            return dialect;
        }

        @Bean
        @ConditionalOnMissingBean({BulkProposalStore.class, BulkExecutionStore.class})
        public JdbcBulkStore jdbcBulkStore(
                ListableBeanFactory beanFactory,
                BulkSqlDialect dialect,
                ObjectMapper mapper,
                ObjectProvider<BulkFlywayMigrationResult> ignoredMigrationOrder,
                ObjectProvider<BulkMessageResolver> messageResolverProvider
        ) {
            // Ensure optional Flyway initializer runs before store bean consumers touch tables.
            ignoredMigrationOrder.getIfAvailable();
            if (dialect.vendor() == BulkSqlDialect.Vendor.POSTGRESQL && dialect.schema() == null) {
                log.warn("praxis.bulk.schema is empty on PostgreSQL; set an explicit schema when using schema-per-tenant or dynamic search_path.");
            }
            DataSource bulkDs = resolveBulkDataSource(beanFactory);
            NamedParameterJdbcTemplate bulkJdbc = beanFactory.containsBean("bulkNamedParameterJdbcTemplate")
                    ? beanFactory.getBean("bulkNamedParameterJdbcTemplate", NamedParameterJdbcTemplate.class)
                    : new NamedParameterJdbcTemplate(bulkDs);
            PlatformTransactionManager bulkTx = resolveBulkTransactionManager(beanFactory, bulkDs);
            return new JdbcBulkStore(
                    bulkJdbc,
                    bulkTx,
                    dialect,
                    mapper,
                    messageResolverProvider.getIfAvailable(BulkMessageResolver::defaults));
        }
    }

    @Configuration(proxyBeanMethods = false)
    @Conditional(BulkEnabledCondition.class)
    @ConditionalOnClass(MeterRegistry.class)
    static class OptionalMicrometerConfiguration {
        @Bean
        @ConditionalOnMissingBean
        @ConditionalOnBean(MeterRegistry.class)
        public BulkMetricsRecorder micrometerBulkMetricsRecorder(MeterRegistry registry) {
            return new MicrometerBulkMetricsRecorder(registry);
        }
    }

    @Bean
    @Conditional(BulkEnabledCondition.class)
    @ConditionalOnMissingBean(name = "springSyncBulkExecutor")
    public SpringSyncBulkExecutor springSyncBulkExecutor(
            ListableBeanFactory beanFactory,
            BulkProposalStore proposalStore,
            BulkExecutionStore executionStore,
            BulkAuthorizationGuard authorizationGuard,
            BulkDiagnosticTranslator diagnosticTranslator,
            PraxisBulkProperties properties,
            ObjectProvider<BulkMessageResolver> messageResolverProvider,
            BulkIntentRedactor intentRedactor
    ) {
        PlatformTransactionManager hostTx = resolveHostTransactionManager(beanFactory);
        boolean allowNestedLeaseRenewal = isIsolatedExecutionStore(beanFactory, executionStore, hostTx);
        return new SpringSyncBulkExecutor(
                hostTx,
                proposalStore,
                executionStore,
                authorizationGuard,
                diagnosticTranslator,
                properties,
                allowNestedLeaseRenewal,
                messageResolverProvider.getIfAvailable(BulkMessageResolver::defaults),
                intentRedactor
        );
    }

    @Bean
    @Conditional(BulkEnabledCondition.class)
    @ConditionalOnMissingBean(BulkOperationEngine.class)
    public BulkOperationEngine bulkOperationEngine(
            BulkProposalStore proposalStore,
            BulkExecutionStore executionStore,
            BulkResourceBindingResolver bindingResolver,
            BulkTenantScopeResolver tenantScopeResolver,
            BulkAuthorizationGuard authorizationGuard,
            BulkIntentRedactor intentRedactor,
            BulkDiagnosticTranslator diagnosticTranslator,
            ObjectProvider<List<BulkExecutor>> executorsProvider,
            ListableBeanFactory beanFactory,
            PraxisBulkProperties properties,
            ObjectMapper mapper,
            ApplicationEventPublisher eventPublisher,
            ObjectProvider<BulkMetricsRecorder> metricsProvider,
            BulkMessageResolver messageResolver
    ) {
        List<BulkExecutor> executors = executorsProvider.getIfAvailable(List::of);
        PlatformTransactionManager hostTx = resolveHostTransactionManager(beanFactory);
        return new DefaultBulkOperationEngine(
                proposalStore,
                executionStore,
                bindingResolver,
                tenantScopeResolver,
                authorizationGuard,
                intentRedactor,
                diagnosticTranslator,
                executors,
                hostTx,
                properties,
                mapper,
                eventPublisher,
                metricsProvider.getIfAvailable(() -> BulkMetricsRecorder.NOOP),
                messageResolver
        );
    }

    @Bean
    @ConditionalOnProperty(prefix = "praxis.bulk", name = "enabled", havingValue = "false")
    @ConditionalOnMissingBean(BulkOperationEngine.class)
    public BulkOperationEngine disabledBulkOperationEngine() {
        return new DisabledBulkOperationEngine();
    }

    @Bean
    @Conditional(BulkEnabledCondition.class)
    @ConditionalOnMissingBean
    public BulkMaintenanceService bulkMaintenanceService(
            BulkProposalStore proposalStore,
            BulkExecutionStore executionStore,
            PraxisBulkProperties properties
    ) {
        return new BulkMaintenanceService(proposalStore, executionStore, properties);
    }

    @Bean
    @ConditionalOnMissingBean(BulkCapabilityContractProvider.class)
    @ConditionalOnBean({
            BulkResourceOperationBindings.class,
            CanonicalOperationResolver.class,
            OpenApiDocumentService.class,
            SchemaReferenceResolver.class,
            CanonicalCapabilityResolver.class
    })
    public BulkCapabilityContractProvider bulkCapabilityContractProvider(
            BulkResourceOperationBindings bindings,
            CanonicalOperationResolver operationResolver,
            OpenApiDocumentService openApiDocuments,
            SchemaReferenceResolver schemaReferences,
            CanonicalCapabilityResolver capabilities,
            BulkResourceBindingResolver bindingResolver,
            BulkAuthorizationGuard authorizationGuard,
            PraxisBulkProperties properties
    ) {
        return new DefaultBulkCapabilityContractProvider(
                bindings,
                operationResolver,
                openApiDocuments,
                schemaReferences,
                capabilities,
                bindingResolver,
                authorizationGuard,
                properties
        );
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
    public BulkExceptionHandler bulkExceptionHandler(
            ObjectProvider<BulkMessageResolver> messageResolverProvider
    ) {
        return new BulkExceptionHandler(messageResolverProvider.getIfAvailable(BulkMessageResolver::defaults));
    }

    @Configuration(proxyBeanMethods = false)
    @Conditional(BulkEnabledCondition.class)
    @ConditionalOnProperty(prefix = "praxis.bulk.maintenance", name = "schedule-enabled", havingValue = "true")
    static class MaintenanceSchedulerConfiguration {
        @Bean
        @ConditionalOnMissingBean
        public BulkMaintenanceScheduler bulkMaintenanceScheduler(
                BulkMaintenanceService maintenanceService,
                PraxisBulkProperties properties
        ) {
            return new BulkMaintenanceScheduler(maintenanceService, properties.getMaintenance().getFixedDelay());
        }
    }

    private static DataSource resolveBulkDataSource(ListableBeanFactory beanFactory) {
        if (beanFactory.containsBean("bulkDataSource")) {
            return beanFactory.getBean("bulkDataSource", DataSource.class);
        }
        String[] names = beanFactory.getBeanNamesForType(DataSource.class, true, false);
        if (beanFactory instanceof ConfigurableListableBeanFactory configurable) {
            for (String name : names) {
                if (configurable.containsBeanDefinition(name)
                        && configurable.getBeanDefinition(name).isPrimary()
                        && !"configDataSource".equals(name)) {
                    return beanFactory.getBean(name, DataSource.class);
                }
            }
        }
        String fallback = null;
        String configFallback = null;
        for (String name : names) {
            if ("dataSource".equals(name)) {
                return beanFactory.getBean(name, DataSource.class);
            }
            if ("configDataSource".equals(name)) {
                configFallback = name;
            } else if (fallback == null) {
                fallback = name;
            }
        }
        if (fallback != null) {
            return beanFactory.getBean(fallback, DataSource.class);
        }
        if (configFallback != null) {
            return beanFactory.getBean(configFallback, DataSource.class);
        }
        return beanFactory.getBean(DataSource.class);
    }

    private static PlatformTransactionManager resolveBulkTransactionManager(
            ListableBeanFactory beanFactory,
            DataSource bulkDs
    ) {
        if (beanFactory.containsBean("bulkTransactionManager")) {
            return beanFactory.getBean("bulkTransactionManager", PlatformTransactionManager.class);
        }
        return new DataSourceTransactionManager(bulkDs);
    }

    private static PlatformTransactionManager resolveHostTransactionManager(ListableBeanFactory beanFactory) {
        String[] names = beanFactory.getBeanNamesForType(PlatformTransactionManager.class, true, false);
        if (beanFactory instanceof ConfigurableListableBeanFactory configurable) {
            for (String name : names) {
                if ("bulkTransactionManager".equals(name)) {
                    continue;
                }
                if (configurable.containsBeanDefinition(name)
                        && configurable.getBeanDefinition(name).isPrimary()) {
                    return beanFactory.getBean(name, PlatformTransactionManager.class);
                }
            }
        }
        String fallback = null;
        String configFallback = null;
        for (String name : names) {
            if ("bulkTransactionManager".equals(name)) {
                continue;
            }
            if ("transactionManager".equals(name)) {
                return beanFactory.getBean(name, PlatformTransactionManager.class);
            }
            if ("configTransactionManager".equals(name)) {
                configFallback = name;
            } else if (fallback == null) {
                fallback = name;
            }
        }
        if (fallback != null) {
            return beanFactory.getBean(fallback, PlatformTransactionManager.class);
        }
        if (configFallback != null) {
            return beanFactory.getBean(configFallback, PlatformTransactionManager.class);
        }
        if (beanFactory.getBeanNamesForType(DataSource.class, true, false).length > 0) {
            for (String dsName : beanFactory.getBeanNamesForType(DataSource.class, true, false)) {
                if (!"bulkDataSource".equals(dsName)) {
                    return new DataSourceTransactionManager(beanFactory.getBean(dsName, DataSource.class));
                }
            }
        }
        return new NoOpTransactionManager();
    }

    private static boolean isIsolatedExecutionStore(
            ListableBeanFactory beanFactory,
            BulkExecutionStore executionStore,
            PlatformTransactionManager hostTx
    ) {
        if (!(executionStore instanceof JdbcBulkStore)) {
            return true;
        }
        if (!beanFactory.containsBean("bulkDataSource")) {
            return false;
        }
        DataSource bulkDs = beanFactory.getBean("bulkDataSource", DataSource.class);
        if (hostTx instanceof DataSourceTransactionManager dtm && dtm.getDataSource() == bulkDs) {
            return false;
        }
        boolean hasDistinctHostDataSource = false;
        for (String dsName : beanFactory.getBeanNamesForType(DataSource.class, true, false)) {
            if (!"bulkDataSource".equals(dsName)) {
                if (beanFactory.getBean(dsName, DataSource.class) == bulkDs) {
                    return false;
                }
                hasDistinctHostDataSource = true;
            }
        }
        return hasDistinctHostDataSource || !(hostTx instanceof DataSourceTransactionManager);
    }

    private static String extractConfiguredJdbcUrl(DataSource dataSource) {
        DataSource current = dataSource;
        Set<DataSource> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        int depth = 0;
        boolean hikariPresent = ClassUtils.isPresent(
                "com.zaxxer.hikari.HikariDataSource",
                PraxisBulkAutoConfiguration.class.getClassLoader());
        while (current != null && depth++ < 8 && visited.add(current)) {
            if (current instanceof AbstractDriverBasedDataSource driverDs) {
                return driverDs.getUrl();
            }
            if (hikariPresent) {
                String hikariUrl = HikariUrlExtractor.extract(current);
                if (hikariUrl != null) {
                    return hikariUrl;
                }
            }
            if (current instanceof DelegatingDataSource delegating) {
                current = delegating.getTargetDataSource();
            } else {
                break;
            }
        }
        return null;
    }

    private static final class HikariUrlExtractor {
        private static String extract(DataSource dataSource) {
            if (dataSource instanceof com.zaxxer.hikari.HikariDataSource hikari) {
                return hikari.getJdbcUrl();
            }
            return null;
        }
    }

    private static String resolveEffectiveSchema(PraxisBulkProperties properties) {
        String bulkUrl = properties.getDatasource().getUrl();
        return resolveEffectiveSchema(properties, bulkUrl, StringUtils.hasText(bulkUrl));
    }

    private static String resolveEffectiveSchema(
            PraxisBulkProperties properties,
            String effectiveUrl,
            boolean hasIsolatedBulkUrl
    ) {
        String primary = hasIsolatedBulkUrl
                ? properties.getDatasource().getSchema()
                : properties.getSchema();
        String secondary = hasIsolatedBulkUrl
                ? properties.getSchema()
                : properties.getDatasource().getSchema();
        if (StringUtils.hasText(primary)) {
            return primary;
        }
        if (StringUtils.hasText(secondary)) {
            return secondary;
        }
        String hinted = BulkDataSourceIsolationAutoConfiguration.extractSchemaHint(effectiveUrl);
        return hinted != null ? hinted : "";
    }

    static final class BulkEnabledCondition implements Condition {
        @Override
        public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
            return context.getEnvironment().getProperty("praxis.bulk.enabled", Boolean.class, true);
        }
    }

    private static final class DisabledBulkOperationEngine implements BulkOperationEngine {
        @Override
        public <F> BulkProposal evaluateUniform(
                org.praxisplatform.bulk.api.BulkOperationContext context,
                BulkUniformEvaluationRequest<?, F> request
        ) {
            throw BulkExecutionException.disabled();
        }

        @Override
        public BulkProposal evaluateItems(
                org.praxisplatform.bulk.api.BulkOperationContext context,
                BulkItemEvaluationRequest<?> request
        ) {
            throw BulkExecutionException.disabled();
        }

        @Override
        public <P, F> BulkProposal evaluateDomainCommand(
                org.praxisplatform.bulk.api.BulkOperationContext context,
                BulkCommandEvaluationRequest<P, ?, F> request
        ) {
            throw BulkExecutionException.disabled();
        }

        @Override
        public BulkProposal evaluateCreate(
                org.praxisplatform.bulk.api.BulkOperationContext context,
                BulkCreateEvaluationRequest<?> request
        ) {
            throw BulkExecutionException.disabled();
        }

        @Override
        public BulkExecution confirm(
                org.praxisplatform.bulk.api.BulkOperationContext context,
                BulkConfirmationRequest request,
                String idempotencyKey
        ) {
            throw BulkExecutionException.disabled();
        }

        @Override
        public BulkProposal getProposal(String resourceKey, UUID proposalId) {
            throw BulkExecutionException.disabled();
        }

        @Override
        public CursorPage<BulkProposalItemResult<Object>> getProposalResults(
                String resourceKey, UUID proposalId, int size, String afterCursor) {
            throw BulkExecutionException.disabled();
        }

        @Override
        public BulkExecution getExecution(String resourceKey, UUID executionId) {
            throw BulkExecutionException.disabled();
        }

        @Override
        public CursorPage<BulkItemResult<Object>> getExecutionResults(
                String resourceKey, UUID executionId, int size, String afterCursor) {
            throw BulkExecutionException.disabled();
        }

        @Override
        public BulkExecution cancelExecution(String resourceKey, UUID executionId) {
            throw BulkExecutionException.disabled();
        }
    }

    public record BulkFlywayMigrationResult(int migrationsExecuted) {}

    public static final class BulkMaintenanceScheduler implements SmartLifecycle {

        private static final Logger log = LoggerFactory.getLogger(BulkMaintenanceScheduler.class);

        private final BulkMaintenanceService maintenanceService;
        private final long delayMillis;
        private final AtomicBoolean running = new AtomicBoolean(false);
        private ScheduledExecutorService executor;

        public BulkMaintenanceScheduler(BulkMaintenanceService maintenanceService, Duration fixedDelay) {
            this.maintenanceService = maintenanceService;
            long rawMillis = fixedDelay == null ? Duration.ofMinutes(5).toMillis() : fixedDelay.toMillis();
            this.delayMillis = Math.max(1_000L, rawMillis);
        }

        @Override
        public void start() {
            if (!running.compareAndSet(false, true)) {
                return;
            }
            ScheduledExecutorService pool = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread thread = new Thread(r, "praxis-bulk-maintenance");
                thread.setDaemon(true);
                return thread;
            });
            this.executor = pool;
            pool.scheduleWithFixedDelay(this::runSafely, delayMillis, delayMillis, TimeUnit.MILLISECONDS);
        }

        private void runSafely() {
            if (!running.get()) {
                return;
            }
            try {
                maintenanceService.runMaintenanceCycle();
            } catch (Throwable ex) {
                log.warn("Unexpected error during scheduled bulk maintenance: {}", ex.getMessage());
            }
        }

        @Override
        public void stop() {
            running.set(false);
            ScheduledExecutorService pool = this.executor;
            this.executor = null;
            if (pool != null) {
                pool.shutdown();
                try {
                    if (!pool.awaitTermination(5, TimeUnit.SECONDS)) {
                        pool.shutdownNow();
                    }
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    pool.shutdownNow();
                }
            }
        }

        @Override
        public boolean isRunning() {
            return running.get();
        }
    }

    private static final class DefaultBulkTenantScopeResolver implements BulkTenantScopeResolver {

        private final boolean securityPresent;
        private final boolean webPresent;
        private final boolean trustTenantHeaders;

        private DefaultBulkTenantScopeResolver(
                boolean securityPresent,
                boolean webPresent,
                boolean trustTenantHeaders
        ) {
            this.securityPresent = securityPresent;
            this.webPresent = webPresent;
            this.trustTenantHeaders = trustTenantHeaders;
        }

        @Override
        public String currentTenantScope() {
            if (trustTenantHeaders && webPresent) {
                var attrs = RequestContextHolder.getRequestAttributes();
                if (attrs instanceof ServletRequestAttributes servletAttrs) {
                    String realm = servletAttrs.getRequest().getHeader("X-Tenant-Realm");
                    if (StringUtils.hasText(realm)) {
                        return validateTenantScopeHeader(realm);
                    }
                    String tenant = servletAttrs.getRequest().getHeader("X-Tenant-ID");
                    if (StringUtils.hasText(tenant)) {
                        return validateTenantScopeHeader(tenant);
                    }
                }
            }
            return "default";
        }

        private static String validateTenantScopeHeader(String raw) {
            StringBuilder cleaned = new StringBuilder(Math.min(raw.length(), 128));
            for (int i = 0; i < raw.length(); i++) {
                char c = raw.charAt(i);
                if (!Character.isISOControl(c)) {
                    cleaned.append(c);
                }
            }
            String trimmed = cleaned.toString().trim();
            if (trimmed.isEmpty() || trimmed.length() > 128) {
                throw BulkExecutionException.badRequest(
                        "BULK_TENANT_SCOPE_INVALID",
                        "Tenant scope header is invalid or exceeds 128 characters.")
                        .withMessageKey("praxis.bulk.protocol.tenant.scope.invalid");
            }
            return trimmed;
        }

        @Override
        public String currentActor() {
            if (securityPresent) {
                return SecurityActorLookup.currentActor();
            }
            return "anonymous";
        }

        static String normalizeActor(String raw) {
            if (raw == null || raw.isBlank()) {
                return "anonymous";
            }
            StringBuilder cleaned = new StringBuilder(raw.length());
            for (int i = 0; i < raw.length(); i++) {
                char c = raw.charAt(i);
                if (!Character.isISOControl(c)) {
                    cleaned.append(c);
                }
            }
            String trimmed = cleaned.toString().trim();
            if (trimmed.isEmpty()) {
                return "anonymous";
            }
            if (trimmed.length() <= 160) {
                return trimmed;
            }
            String prefix = trimmed.substring(0, 127);
            if (Character.isHighSurrogate(prefix.charAt(prefix.length() - 1))) {
                prefix = prefix.substring(0, prefix.length() - 1);
            }
            return prefix + ":" + sha256HexPrefix32(trimmed);
        }

        private static String sha256HexPrefix32(String value) {
            try {
                byte[] digest = MessageDigest.getInstance("SHA-256")
                        .digest(value.getBytes(StandardCharsets.UTF_8));
                return HexFormat.of().formatHex(digest).substring(0, 32);
            } catch (NoSuchAlgorithmException ex) {
                throw new IllegalStateException("SHA-256 unavailable", ex);
            }
        }

        @Override
        public String currentCorrelationId() {
            if (webPresent) {
                var attrs = RequestContextHolder.getRequestAttributes();
                if (attrs instanceof ServletRequestAttributes servletAttrs) {
                    String correlation = servletAttrs.getRequest().getHeader("X-Correlation-ID");
                    if (StringUtils.hasText(correlation)) {
                        String trimmed = correlation.trim();
                        return trimmed.length() > 128 ? trimmed.substring(0, 128) : trimmed;
                    }
                }
            }
            return null;
        }
    }

    private static final class SecurityActorLookup {
        private static String currentActor() {
            Authentication auth = SecurityContextHolder.getContext().getAuthentication();
            if (auth != null && auth.isAuthenticated() && StringUtils.hasText(auth.getName())) {
                return DefaultBulkTenantScopeResolver.normalizeActor(auth.getName());
            }
            return "anonymous";
        }
    }

    private static final class MicrometerBulkMetricsRecorder implements BulkMetricsRecorder {

        private final MeterRegistry registry;

        private MicrometerBulkMetricsRecorder(MeterRegistry registry) {
            this.registry = registry;
        }

        @Override
        public void recordEvaluation(
                String resourceKey,
                BulkMode mode,
                BulkProposalStatus status,
                int targetCount,
                long durationNanos
        ) {
            registry.counter(
                    "praxis.bulk.evaluations",
                    "resource", resourceKey,
                    "mode", mode.name(),
                    "status", status.name()
            ).increment();
            registry.summary("praxis.bulk.items", "stage", "evaluation", "resource", resourceKey)
                    .record(targetCount);
            Timer.builder("praxis.bulk.duration")
                    .tag("stage", "evaluation")
                    .tag("resource", resourceKey)
                    .register(registry)
                    .record(durationNanos, TimeUnit.NANOSECONDS);
        }

        @Override
        public void recordExecution(
                String resourceKey,
                BulkMode mode,
                BulkExecutionMode executionMode,
                ActionCollectionAtomicity atomicity,
                BulkExecutionStatus status,
                long targetCount,
                long durationNanos
        ) {
            registry.counter(
                    "praxis.bulk.executions",
                    "resource", resourceKey,
                    "mode", mode.name(),
                    "executionMode", executionMode.name(),
                    "atomicity", atomicity.name(),
                    "status", status.name()
            ).increment();
            registry.summary("praxis.bulk.items", "stage", "execution", "resource", resourceKey)
                    .record(targetCount);
            Timer.builder("praxis.bulk.duration")
                    .tag("stage", "execution")
                    .tag("resource", resourceKey)
                    .register(registry)
                    .record(durationNanos, TimeUnit.NANOSECONDS);
        }
    }

    private static final class NoOpTransactionManager extends AbstractPlatformTransactionManager {
        @Override protected Object doGetTransaction() throws TransactionException { return new Object(); }
        @Override protected void doBegin(Object transaction, TransactionDefinition definition) throws TransactionException {}
        @Override protected void doCommit(DefaultTransactionStatus status) throws TransactionException {}
        @Override protected void doRollback(DefaultTransactionStatus status) throws TransactionException {}
    }
}
