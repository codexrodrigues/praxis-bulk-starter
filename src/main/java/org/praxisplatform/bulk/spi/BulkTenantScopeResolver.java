package org.praxisplatform.bulk.spi;

import java.util.function.Supplier;

/** Resolves tenant scope, authenticated actor, and correlation ID for bulk operations. */
public interface BulkTenantScopeResolver {

    String currentTenantScope();

    String currentActor();

    default String currentCorrelationId() {
        return null;
    }

    default <T> T runInScope(String tenantScope, String actor, Supplier<T> action) {
        return action.get();
    }
}
