package org.praxisplatform.bulk.spi;

import java.util.List;

/**
 * Modular SPI allowing domain modules and host applications to contribute explicit
 * {@link BulkResourceBinding} definitions (for example atomic multi-entity workflows or custom
 * command adapters) without maintaining a monolithic central resource registry enum.
 *
 * <p>Explicit contributions take precedence over annotation-based auto-discovery in
 * {@code CompositeBulkResourceBindingResolver}. Duplicate {@code resourceKey} entries across
 * explicit contributors fail closed at startup.</p>
 */
@FunctionalInterface
public interface BulkResourceBindingContributor {

    /**
     * Contributes zero or more explicit resource bindings.
     *
     * @param context lazy infrastructure context
     * @return immutable or mutable list of bindings (must not contain {@code null} elements)
     */
    List<BulkResourceBinding<?, ?>> contribute(BulkBindingContributionContext context);
}
