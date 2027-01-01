package org.praxisplatform.bulk.spi;

import java.util.List;
import org.praxisplatform.bulk.api.BulkExecutionException;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.bulk.model.StoredItemReadView;
import org.praxisplatform.uischema.bulk.BulkApprovalPolicy;

/**
 * Host authorization &amp; feature-flag guard replacing legacy database CAS publication state.
 * Default read/confirm authorization is fail-closed: only the creating actor can confirm or read
 * proposals/executions under {@link BulkApprovalPolicy#SINGLE_OWNER}. Under
 * {@link BulkApprovalPolicy#FOUR_EYES}, confirmation requires a different actor from the proposal
 * creator and execution receipts are readable by both creator and approver in the same tenant scope.
 */
public interface BulkAuthorizationGuard {

    default boolean isOperationEnabled(String resourceKey, String operationId) {
        return true;
    }

    default void checkOperationAllowed(BulkOperationContext context) {
        if (!isOperationEnabled(context.resourceKey(), context.operationId())) {
            throw BulkExecutionException.forbidden(
                    "Bulk operation is not enabled for the current context: " + context.operationId())
                    .withMessageKey("praxis.bulk.protocol.forbidden");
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
        if (!sameActor(ownerActor, currentActor)) {
            throw BulkExecutionException.forbidden(
                    "Requester is not authorized to access this bulk resource.")
                    .withMessageKey("praxis.bulk.protocol.forbidden");
        }
    }

    /**
     * Policy-aware proposal read check: {@link BulkApprovalPolicy#FOUR_EYES} allows reviewers in the
     * same {@code tenantScope} to inspect the redacted proposal before confirming, while still
     * preserving host overrides of {@link #checkReadAllowed} (such as role or tier checks).
     */
    default void checkProposalReadAllowed(
            String tenantScope,
            String resourceKey,
            String operationId,
            String ownerActor,
            String currentActor,
            BulkApprovalPolicy approvalPolicy
    ) {
        if (approvalPolicy == BulkApprovalPolicy.FOUR_EYES) {
            String normalizedCurrent = normalizeActor(currentActor);
            if (normalizedCurrent == null) {
                throw BulkExecutionException.forbidden(
                        "Requester is not authorized to access this bulk resource.");
            }
            checkReadAllowed(tenantScope, resourceKey, operationId, normalizedCurrent, normalizedCurrent);
            return;
        }
        checkReadAllowed(tenantScope, resourceKey, operationId, ownerActor, currentActor);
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
     * Policy-aware proposal items read check.
     */
    default void checkProposalItemsReadAllowed(
            String tenantScope,
            String resourceKey,
            String operationId,
            String ownerActor,
            String currentActor,
            BulkApprovalPolicy approvalPolicy,
            List<StoredItemReadView> items
    ) {
        if (approvalPolicy == BulkApprovalPolicy.FOUR_EYES) {
            String normalizedCurrent = normalizeActor(currentActor);
            if (normalizedCurrent == null) {
                throw BulkExecutionException.forbidden(
                        "Requester is not authorized to access this bulk resource.");
            }
            checkItemsReadAllowed(tenantScope, resourceKey, operationId, normalizedCurrent, normalizedCurrent, items);
            return;
        }
        checkItemsReadAllowed(tenantScope, resourceKey, operationId, ownerActor, currentActor, items);
    }

    /**
     * Execution read check authorizing both the proposal creator ({@code ownerActor}) and the
     * confirming approver ({@code approverActor}) within the same {@code tenantScope}.
     */
    default void checkExecutionReadAllowed(
            String tenantScope,
            String resourceKey,
            String operationId,
            String ownerActor,
            String approverActor,
            String currentActor
    ) {
        if (sameActor(approverActor, currentActor)) {
            checkReadAllowed(tenantScope, resourceKey, operationId, approverActor, currentActor);
            return;
        }
        if (sameActor(ownerActor, currentActor)) {
            checkReadAllowed(tenantScope, resourceKey, operationId, ownerActor, currentActor);
            return;
        }
        checkReadAllowed(tenantScope, resourceKey, operationId, approverActor, currentActor);
    }

    /**
     * Execution item results read check authorizing both creator and approver within the same
     * {@code tenantScope}, while preserving host item-level scope checks.
     */
    default void checkExecutionItemsReadAllowed(
            String tenantScope,
            String resourceKey,
            String operationId,
            String ownerActor,
            String approverActor,
            String currentActor,
            List<StoredItemReadView> items
    ) {
        if (sameActor(approverActor, currentActor)) {
            checkItemsReadAllowed(tenantScope, resourceKey, operationId, approverActor, currentActor, items);
            return;
        }
        if (sameActor(ownerActor, currentActor)) {
            checkItemsReadAllowed(tenantScope, resourceKey, operationId, ownerActor, currentActor, items);
            return;
        }
        checkItemsReadAllowed(tenantScope, resourceKey, operationId, approverActor, currentActor, items);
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

    /**
     * Policy-aware confirm check: {@link BulkApprovalPolicy#FOUR_EYES} requires
     * {@code currentActor != ownerActor} (second approver) and preserves host overrides of
     * {@link #checkConfirmAllowed(String, String, String, String, String)}.
     */
    default void checkConfirmAllowed(
            String tenantScope,
            String resourceKey,
            String operationId,
            String ownerActor,
            String currentActor,
            BulkApprovalPolicy approvalPolicy
    ) {
        if (approvalPolicy == BulkApprovalPolicy.FOUR_EYES) {
            String normalizedOwner = normalizeActor(ownerActor);
            String normalizedCurrent = normalizeActor(currentActor);
            if (normalizedOwner == null || normalizedCurrent == null || normalizedOwner.equals(normalizedCurrent)) {
                throw BulkExecutionException.forbidden(
                        "Four-eyes approval requires a confirming actor different from the proposal creator.")
                        .withMessageKey("praxis.bulk.protocol.forbidden.four.eyes");
            }
            checkConfirmAllowed(tenantScope, resourceKey, operationId, normalizedCurrent, normalizedCurrent);
            return;
        }
        checkConfirmAllowed(tenantScope, resourceKey, operationId, ownerActor, currentActor);
    }

    default boolean isTargetAllowed(BulkOperationContext context, Object domainId) {
        return true;
    }

    private static String normalizeActor(String actor) {
        if (actor == null) {
            return null;
        }
        String trimmed = actor.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    private static boolean sameActor(String left, String right) {
        String a = normalizeActor(left);
        String b = normalizeActor(right);
        return a != null && a.equals(b);
    }
}
