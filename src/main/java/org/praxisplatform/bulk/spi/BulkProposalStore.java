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
}
