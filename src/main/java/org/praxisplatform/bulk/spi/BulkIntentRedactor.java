package org.praxisplatform.bulk.spi;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.uischema.bulk.BulkCreateItem;
import org.praxisplatform.uischema.bulk.BulkFieldChange;
import org.praxisplatform.uischema.bulk.BulkItemChange;
import org.praxisplatform.uischema.command.ResourceCommandMessage;

/**
 * Produces PII-safe representations for persisted {@code redacted_intent_json}, {@code facts_json},
 * and {@code diagnostics_json}. Implementations must never persist or expose raw personal or
 * sensitive field values.
 */
public interface BulkIntentRedactor {

    JsonNode redactUniform(
            BulkOperationContext context,
            int targetCount,
            List<BulkFieldChange> changes
    );

    JsonNode redactItems(
            BulkOperationContext context,
            List<? extends BulkItemChange<?>> items
    );

    JsonNode redactCommand(
            BulkOperationContext context,
            int targetCount,
            Object parameters
    );

    default JsonNode redactCreate(
            BulkOperationContext context,
            List<? extends BulkCreateItem<?>> items
    ) {
        ObjectNode root = JsonNodeFactory.instance.objectNode();
        root.put("mode", context.mode().name());
        root.put("targetCount", items == null ? 0 : items.size());
        root.putArray("fields");
        return root;
    }

    default JsonNode redactFacts(
            BulkOperationContext context,
            JsonNode facts
    ) {
        return facts;
    }

    default List<ResourceCommandMessage> redactDiagnostics(
            BulkOperationContext context,
            List<ResourceCommandMessage> diagnostics
    ) {
        return diagnostics == null ? List.of() : diagnostics;
    }
}
