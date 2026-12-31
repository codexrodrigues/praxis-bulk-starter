package org.praxisplatform.bulk.spi;

import com.fasterxml.jackson.databind.JsonNode;
import org.praxisplatform.uischema.service.base.ResourceMutationContext;

/**
 * Domain adapter for evaluating and persisting {@code BULK_CREATE} items.
 *
 * <p>Evaluation runs inside a rollback-only dry-run transaction ({@code setReadOnly(false)} +
 * {@code setRollbackOnly()}) so implementations must not invoke database sequences
 * ({@code nextval()}) or produce external side effects during {@link #evaluateCreate}.</p>
 */
public interface BulkDomainCreateAdapter<ID> {

    /**
     * Dry-run result for one create item.
     *
     * @param plan normalized create payload stored transiently on {@code praxis_bulk_proposal_item.plan_json}
     *             and purged immediately upon consumption, cancellation, or expiration
     * @param facts optional non-PII authorization/scope facts (must never contain personal data)
     */
    record CreateCandidate(
            JsonNode plan,
            JsonNode facts
    ) {}

    /**
     * Validates a single create item in evaluation mode without persisting state or consuming sequences.
     */
    CreateCandidate evaluateCreate(
            int ordinal,
            String clientItemId,
            JsonNode payload,
            ResourceMutationContext mutationContext
    );

    /**
     * Persists a previously evaluated create plan and returns the created domain identity.
     */
    ID create(
            JsonNode plan,
            ResourceMutationContext mutationContext
    );

    /**
     * Releases transient evaluation state after evaluating an item or batch.
     */
    default void discardEvaluationState() {}
}
