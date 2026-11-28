package org.praxisplatform.bulk.engine;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.Objects;
import java.util.TreeSet;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.bulk.spi.BulkIntentRedactor;
import org.praxisplatform.uischema.bulk.BulkFieldChange;
import org.praxisplatform.uischema.bulk.BulkItemChange;

/**
 * Default PII/LGPD-safe {@link BulkIntentRedactor}: records only operation mode, target count,
 * and sorted field names without ever persisting or exposing raw input values.
 */
public class DefaultBulkIntentRedactor implements BulkIntentRedactor {

    private final ObjectMapper mapper;

    public DefaultBulkIntentRedactor(ObjectMapper mapper) {
        this.mapper = Objects.requireNonNull(mapper, "mapper is required");
    }

    @Override
    public JsonNode redactUniform(
            BulkOperationContext context,
            int targetCount,
            List<BulkFieldChange> changes
    ) {
        TreeSet<String> fieldNames = new TreeSet<>();
        if (changes != null) {
            for (BulkFieldChange change : changes) {
                if (change != null && change.field() != null && !change.field().isBlank()) {
                    fieldNames.add(change.field());
                }
            }
        }
        return buildNode(context, targetCount, fieldNames, null);
    }

    @Override
    public JsonNode redactItems(
            BulkOperationContext context,
            List<? extends BulkItemChange<?>> items
    ) {
        TreeSet<String> fieldNames = new TreeSet<>();
        int count = items == null ? 0 : items.size();
        if (items != null) {
            for (BulkItemChange<?> item : items) {
                if (item != null && item.changes() != null) {
                    for (BulkFieldChange change : item.changes()) {
                        if (change != null && change.field() != null && !change.field().isBlank()) {
                            fieldNames.add(change.field());
                        }
                    }
                }
            }
        }
        return buildNode(context, count, fieldNames, null);
    }

    @Override
    public JsonNode redactCommand(
            BulkOperationContext context,
            int targetCount,
            Object parameters
    ) {
        TreeSet<String> paramNames = new TreeSet<>();
        if (parameters != null) {
            JsonNode tree = parameters instanceof JsonNode node ? node : mapper.valueToTree(parameters);
            if (tree != null && tree.isObject()) {
                tree.fieldNames().forEachRemaining(paramNames::add);
            }
        }
        return buildNode(context, targetCount, paramNames, context.operationId());
    }

    private ObjectNode buildNode(
            BulkOperationContext context,
            int targetCount,
            TreeSet<String> fieldNames,
            String operationId
    ) {
        ObjectNode root = mapper.createObjectNode();
        root.put("mode", context.mode().name());
        root.put("targetCount", targetCount);
        if (operationId != null) {
            root.put("operationId", operationId);
        }
        ArrayNode fields = root.putArray("fields");
        fieldNames.forEach(fields::add);
        return root;
    }
}
