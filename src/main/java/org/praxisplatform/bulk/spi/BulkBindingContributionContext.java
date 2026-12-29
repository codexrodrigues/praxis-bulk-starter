package org.praxisplatform.bulk.spi;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.Validator;
import java.util.Objects;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;
import org.praxisplatform.uischema.bulk.BulkResourceOperationBindings;
import org.praxisplatform.uischema.concurrency.ResourceVersionEtagService;
import org.praxisplatform.uischema.concurrency.ResourceVersionScope;
import org.praxisplatform.uischema.concurrency.ResourceVersionScopeProvider;
import org.praxisplatform.uischema.openapi.CanonicalOperationResolver;
import org.praxisplatform.uischema.openapi.OpenApiDocumentService;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.beans.factory.ObjectProvider;

/**
 * Lazy, thread-safe context supplied to {@link BulkResourceBindingContributor}s and the
 * annotation-driven {@code AutoDiscoveredBulkResourceBindingResolver}.
 *
 * <p>Uses {@link ObjectProvider} lookups internally so resolving controllers, OpenAPI documents,
 * or bulk operation bindings never triggers premature initialization cycles during Spring
 * context refresh.</p>
 */
public final class BulkBindingContributionContext {

    private static final ResourceVersionScopeProvider GLOBAL_SCOPE = () -> ResourceVersionScope.GLOBAL;

    private final ListableBeanFactory beanFactory;
    private final ObjectProvider<ObjectMapper> objectMapperProvider;
    private final ObjectProvider<Validator> validatorProvider;
    private final ObjectProvider<ResourceVersionEtagService> etagServiceProvider;
    private final ObjectProvider<ResourceVersionScopeProvider> scopeProvider;
    private final ObjectProvider<CanonicalOperationResolver> operationResolverProvider;
    private final ObjectProvider<OpenApiDocumentService> openApiDocumentServiceProvider;
    private final ObjectProvider<BulkResourceOperationBindings> operationBindingsProvider;

    public BulkBindingContributionContext(
            ListableBeanFactory beanFactory,
            ObjectProvider<ObjectMapper> objectMapperProvider,
            ObjectProvider<Validator> validatorProvider,
            ObjectProvider<ResourceVersionEtagService> etagServiceProvider,
            ObjectProvider<ResourceVersionScopeProvider> scopeProvider,
            ObjectProvider<CanonicalOperationResolver> operationResolverProvider,
            ObjectProvider<OpenApiDocumentService> openApiDocumentServiceProvider,
            ObjectProvider<BulkResourceOperationBindings> operationBindingsProvider
    ) {
        this.beanFactory = Objects.requireNonNull(beanFactory, "beanFactory is required");
        this.objectMapperProvider = Objects.requireNonNull(objectMapperProvider, "objectMapperProvider is required");
        this.validatorProvider = Objects.requireNonNull(validatorProvider, "validatorProvider is required");
        this.etagServiceProvider = Objects.requireNonNull(etagServiceProvider, "etagServiceProvider is required");
        this.scopeProvider = Objects.requireNonNull(scopeProvider, "scopeProvider is required");
        this.operationResolverProvider = Objects.requireNonNull(operationResolverProvider, "operationResolverProvider is required");
        this.openApiDocumentServiceProvider = Objects.requireNonNull(openApiDocumentServiceProvider, "openApiDocumentServiceProvider is required");
        this.operationBindingsProvider = Objects.requireNonNull(operationBindingsProvider, "operationBindingsProvider is required");
    }

    /** Returns the backing {@link ListableBeanFactory}. */
    public ListableBeanFactory beanFactory() {
        return beanFactory;
    }

    /** Returns the active Jackson {@link ObjectMapper}. */
    public ObjectMapper objectMapper() {
        return objectMapperProvider.getObject();
    }

    /** Returns the optional Jakarta {@link Validator}, when registered. */
    public @Nullable Validator validator() {
        return validatorProvider.getIfAvailable();
    }

    /** Returns the optional {@link ResourceVersionEtagService}, when registered. */
    public @Nullable ResourceVersionEtagService etagService() {
        return etagServiceProvider.getIfAvailable();
    }

    /** Returns the active {@link ResourceVersionScopeProvider}, defaulting to {@link ResourceVersionScope#GLOBAL}. */
    public ResourceVersionScopeProvider versionScopeProvider() {
        return scopeProvider.getIfAvailable(() -> GLOBAL_SCOPE);
    }

    /** Returns a lazy {@link Supplier} resolving the active {@link ResourceVersionScope}. */
    public Supplier<ResourceVersionScope> versionScopeSupplier() {
        return () -> versionScopeProvider().currentScope();
    }

    /** Returns the optional {@link CanonicalOperationResolver}, when registered. */
    public @Nullable CanonicalOperationResolver operationResolver() {
        return operationResolverProvider.getIfAvailable();
    }

    /** Returns the optional {@link OpenApiDocumentService}, when registered. */
    public @Nullable OpenApiDocumentService openApiDocumentService() {
        return openApiDocumentServiceProvider.getIfAvailable();
    }

    /** Returns the optional {@link BulkResourceOperationBindings}, when registered. */
    public @Nullable BulkResourceOperationBindings operationBindings() {
        return operationBindingsProvider.getIfAvailable();
    }
}
