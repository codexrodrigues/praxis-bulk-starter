package org.praxisplatform.bulk.spi;

import java.util.Optional;

/** Resolves domain adapters and editable-field metadata for a governed resourceKey. */
@FunctionalInterface
public interface BulkResourceBindingResolver {

    Optional<BulkResourceBinding<?, ?>> resolve(String resourceKey);
}
