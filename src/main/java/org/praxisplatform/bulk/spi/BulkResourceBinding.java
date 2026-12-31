package org.praxisplatform.bulk.spi;

import java.util.Map;
import java.util.Objects;
import org.praxisplatform.uischema.bulk.BulkDomainCommandAdapter;
import org.praxisplatform.uischema.bulk.BulkDomainResourceAdapter;
import org.praxisplatform.uischema.bulk.BulkEditableFields;
import org.praxisplatform.uischema.bulk.BulkIdentityCodec;

/** Structural resource binding connecting a resourceKey to its domain adapters and identity codec. */
public record BulkResourceBinding<ID, F>(
        String resourceKey,
        BulkDomainResourceAdapter<ID, F> domainAdapter,
        BulkIdentityCodec<?, ID> identityCodec,
        BulkEditableFields editableFields,
        Map<String, BulkDomainCommandAdapter<ID>> commandAdapters,
        Map<String, BulkAtomicCommandHandler<ID>> atomicCommandHandlers,
        BulkDomainCreateAdapter<ID> createAdapter
) {
    public BulkResourceBinding {
        if (resourceKey == null || resourceKey.isBlank()) {
            throw new IllegalArgumentException("resourceKey must not be blank");
        }
        Objects.requireNonNull(domainAdapter, "domainAdapter is required");
        Objects.requireNonNull(identityCodec, "identityCodec is required");
        commandAdapters = commandAdapters == null ? Map.of() : Map.copyOf(commandAdapters);
        atomicCommandHandlers = atomicCommandHandlers == null ? Map.of() : Map.copyOf(atomicCommandHandlers);
    }

    public BulkResourceBinding(
            String resourceKey,
            BulkDomainResourceAdapter<ID, F> domainAdapter,
            BulkIdentityCodec<?, ID> identityCodec,
            BulkEditableFields editableFields,
            Map<String, BulkDomainCommandAdapter<ID>> commandAdapters,
            Map<String, BulkAtomicCommandHandler<ID>> atomicCommandHandlers
    ) {
        this(resourceKey, domainAdapter, identityCodec, editableFields, commandAdapters, atomicCommandHandlers, null);
    }

    public BulkResourceBinding(
            String resourceKey,
            BulkDomainResourceAdapter<ID, F> domainAdapter,
            BulkIdentityCodec<?, ID> identityCodec,
            BulkEditableFields editableFields,
            Map<String, BulkDomainCommandAdapter<ID>> commandAdapters
    ) {
        this(resourceKey, domainAdapter, identityCodec, editableFields, commandAdapters, Map.of(), null);
    }
}
