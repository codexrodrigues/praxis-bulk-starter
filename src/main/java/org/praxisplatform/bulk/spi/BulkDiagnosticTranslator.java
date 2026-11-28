package org.praxisplatform.bulk.spi;

import java.util.Map;
import java.util.Objects;
import org.praxisplatform.bulk.api.BulkOperationContext;
import org.praxisplatform.uischema.bulk.BulkItemStatus;
import org.praxisplatform.uischema.command.ResourceCommandMessage;

/** Maps domain/validation/version exceptions to public bulk item outcomes and sanitized messages. */
@FunctionalInterface
public interface BulkDiagnosticTranslator {

    record TranslatedFailure(BulkItemStatus itemStatus, ResourceCommandMessage message) {
        public TranslatedFailure {
            Objects.requireNonNull(itemStatus, "itemStatus is required");
            Objects.requireNonNull(message, "message is required");
            if (message.target() != null || (message.metadata() != null && !message.metadata().isEmpty())) {
                message = new ResourceCommandMessage(
                        message.category(),
                        message.code(),
                        message.message(),
                        null,
                        Map.of()
                );
            }
        }
    }

    TranslatedFailure translate(BulkOperationContext context, Throwable error);
}
