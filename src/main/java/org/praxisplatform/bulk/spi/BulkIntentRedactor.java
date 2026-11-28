package org.praxisplatform.bulk.spi;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.uischema.bulk.BulkFieldChange;
import org.praxisplatform.uischema.bulk.BulkItemChange;

/**
 * Produces the PII-safe {@code redactedIntent} JSON stored and returned on public {@code BulkProposal}
 * responses. Implementations must never include raw personal or sensitive field values.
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
}
