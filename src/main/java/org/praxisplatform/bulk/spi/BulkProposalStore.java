package org.praxisplatform.bulk.spi;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.praxisplatform.bulk.model.StoredBulkProposal;
import org.praxisplatform.bulk.model.StoredBulkProposalItem;
import org.praxisplatform.uischema.bulk.BulkProposalItemResult;
import org.praxisplatform.uischema.dto.CursorPage;

/** Pluggable persistence boundary for evaluated bulk proposals and their per-target items. */
public interface BulkProposalStore {

    void saveProposal(StoredBulkProposal proposal, List<StoredBulkProposalItem> items);

    Optional<StoredBulkProposal> findProposal(String tenantScope, String resourceKey, UUID proposalId);

    CursorPage<StoredBulkProposalItem> findProposalItems(
            String tenantScope,
            String resourceKey,
            UUID proposalId,
            int size,
            Integer afterOrdinal
    );

    /** Streams decision-filtered items in ascending ordinal order for execution or batch chunking. */
    List<StoredBulkProposalItem> findProposalItemsByDecision(
            UUID proposalId,
            BulkProposalItemResult.Decision decision,
            Integer afterOrdinal,
            int limit
    );

    int purgeExpiredProposals(Instant unconsumedCutoff, Instant consumedCutoff, int limit);

    /**
     * Immediately clears transient execution plans ({@code praxis_bulk_proposal_item.plan_json}
     * and {@code praxis_bulk_proposal.shared_plan_json}) for the given proposal while preserving
     * redacted audit metadata.
     */
    default void purgeProposalPlans(UUID proposalId) {}
}
