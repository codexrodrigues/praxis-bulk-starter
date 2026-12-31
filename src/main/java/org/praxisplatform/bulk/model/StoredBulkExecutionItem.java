package org.praxisplatform.bulk.model;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.praxisplatform.uischema.bulk.BulkItemResult;
import org.praxisplatform.uischema.bulk.BulkItemStatus;
import org.praxisplatform.uischema.command.ResourceCommandMessage;

/** Stored item-level execution receipt (no sensitive plan payload). */
public record StoredBulkExecutionItem(
        UUID executionId,
        int ordinal,
        String targetWireId,
        WireIdType targetWireIdType,
        BulkItemStatus status,
        JsonNode facts,
        List<ResourceCommandMessage> diagnostics,
        Instant recordedAt,
        String createdWireId
) {
    public StoredBulkExecutionItem(
            UUID executionId,
            int ordinal,
            String targetWireId,
            WireIdType targetWireIdType,
            BulkItemStatus status,
            JsonNode facts,
            List<ResourceCommandMessage> diagnostics,
            Instant recordedAt
    ) {
        this(executionId, ordinal, targetWireId, targetWireIdType, status, facts, diagnostics, recordedAt, null);
    }

    public Object wireIdentity() {
        return targetWireIdType.toWireObject(targetWireId);
    }

    public BulkItemResult<Object> toPublicItemResult() {
        return new BulkItemResult<>(wireIdentity(), status, diagnostics, createdWireId);
    }
}
