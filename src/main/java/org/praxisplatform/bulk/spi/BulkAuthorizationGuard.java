package org.praxisplatform.bulk.spi;

import java.util.List;
import java.util.Objects;
import org.praxisplatform.bulk.api.BulkExecutionException;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.bulk.model.StoredItemReadView;

/**
 * Host authorization &amp; feature-flag guard replacing legacy database CAS publication state.
 * Default read/confirm authorization is fail-closed: only the creating actor can confirm or read
 * proposals/executions.
 */
public interface BulkAuthorizationGuard {

    default boolean isOperationEnabled(String resourceKey, String operationId) {
        return true;
    }

    default void checkOperationAllowed(BulkOperationContext context) {
        if (!isOperationEnabled(context.resourceKey(), context.operationId())) {
            throw BulkExecutionException.forbidden(
                    "Bulk operation is not enabled for the current context: " + context.operationId());
        }
    }

    /**
     * Fail-closed default read check: requester must match the creator recorded on the proposal/execution.
     */
    default void checkReadAllowed(
            String tenantScope,
            String resourceKey,
            String operationId,
            String ownerActor,
            String currentActor
    ) {
        if (!Objects.equals(ownerActor, currentActor)) {
            throw BulkExecutionException.forbidden(
                    "Requester is not authorized to access this bulk resource.");
        }
    }

    /**
     * Optional fine-grained authorization hook over paged item {@code facts} (for example
     * verifying organization/tenant scope per page before returning proposal/execution items).
     */
    default void checkItemsReadAllowed(
            String tenantScope,
            String resourceKey,
            String operationId,
            String ownerActor,
            String currentActor,
            List<StoredItemReadView> items
    ) {
        checkReadAllowed(tenantScope, resourceKey, operationId, ownerActor, currentActor);
    }

    /**
     * Fail-closed default confirm check: requester must match the creator recorded on the proposal.
     */
    default void checkConfirmAllowed(
            String tenantScope,
            String resourceKey,
            String operationId,
            String ownerActor,
            String currentActor
    ) {
        checkReadAllowed(tenantScope, resourceKey, operationId, ownerActor, currentActor);
    }

    default boolean isTargetAllowed(BulkOperationContext context, Object domainId) {
        return true;
    }
}
