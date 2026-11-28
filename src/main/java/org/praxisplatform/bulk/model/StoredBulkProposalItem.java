package org.praxisplatform.bulk.model;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.UUID;
import org.praxisplatform.uischema.bulk.BulkProposalItemResult;
import org.praxisplatform.uischema.command.ResourceCommandMessage;

/** Stored target evaluation item inside a bulk proposal. */
public record StoredBulkProposalItem(
        UUID proposalId,
        int ordinal,
        String targetWireId,
        WireIdType targetWireIdType,
        String observedVersion,
        BulkProposalItemResult.Decision decision,
        JsonNode plan,
        JsonNode facts,
        List<ResourceCommandMessage> diagnostics
) {
    public Object wireIdentity() {
        return targetWireIdType.toWireObject(targetWireId);
    }

    public BulkProposalItemResult<Object> toPublicItemResult() {
        return new BulkProposalItemResult<>(wireIdentity(), decision, diagnostics);
    }
}
