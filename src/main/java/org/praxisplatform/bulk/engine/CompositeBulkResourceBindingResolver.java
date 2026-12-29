package org.praxisplatform.bulk.engine;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.jspecify.annotations.Nullable;
import org.praxisplatform.bulk.spi.BulkBindingContributionContext;
import org.praxisplatform.bulk.spi.BulkResourceBinding;
import org.praxisplatform.bulk.spi.BulkResourceBindingContributor;
import org.praxisplatform.bulk.spi.BulkResourceBindingResolver;
import org.praxisplatform.uischema.spi.PraxisContributorComposer;

/**
 * Composes explicit {@link BulkResourceBindingContributor} registrations and direct
 * {@link BulkResourceBinding} beans with an optional auto-discovery fallback resolver.
 *
 * <p>Explicit contributors are ordered deterministically via {@link PraxisContributorComposer} and
 * validated fail-closed: registering two explicit bindings for the same {@code resourceKey}
 * throws {@link IllegalStateException} immediately on construction. Explicit bindings always
 * take precedence over {@code fallbackResolver}.</p>
 */
public final class CompositeBulkResourceBindingResolver implements BulkResourceBindingResolver {

    private final Map<String, BulkResourceBinding<?, ?>> explicitBindings;
    private final @Nullable BulkResourceBindingResolver fallbackResolver;

    /**
     * Creates a composite resolver from ordered explicit contributors, optional direct bindings,
     * and an optional fallback resolver.
     *
     * @param contributors explicit contributor SPI implementations
     * @param context lazy contribution context passed to contributors
     * @param directBindings optional direct {@link BulkResourceBinding} beans
     * @param fallbackResolver optional auto-discovery fallback resolver
     * @throws IllegalStateException if two explicit bindings register the same {@code resourceKey}
     */
    public CompositeBulkResourceBindingResolver(
            @Nullable Collection<BulkResourceBindingContributor> contributors,
            BulkBindingContributionContext context,
            @Nullable Collection<BulkResourceBinding<?, ?>> directBindings,
            @Nullable BulkResourceBindingResolver fallbackResolver
    ) {
        Objects.requireNonNull(context, "context is required");
        List<BulkResourceBindingContributor> orderedContributors =
                PraxisContributorComposer.composeOrdered(contributors);

        Map<String, BulkResourceBinding<?, ?>> collected = new LinkedHashMap<>(
                PraxisContributorComposer.collectUnique(
                        orderedContributors,
                        contributor -> {
                            List<BulkResourceBinding<?, ?>> contributed = contributor.contribute(context);
                            return contributed == null ? List.of() : contributed;
                        },
                        BulkResourceBinding::resourceKey,
                        "BulkResourceBinding"
                )
        );

        if (directBindings != null) {
            for (BulkResourceBinding<?, ?> binding : directBindings) {
                if (binding == null) {
                    throw new IllegalStateException("Direct BulkResourceBinding collection must not contain null entries.");
                }
                String key = binding.resourceKey().trim();
                BulkResourceBinding<?, ?> existing = collected.putIfAbsent(key, binding);
                if (existing != null) {
                    throw new IllegalStateException(
                            "Duplicate BulkResourceBinding key '" + key + "' declared directly "
                                    + "(already contributed explicitly).");
                }
            }
        }

        this.explicitBindings = Map.copyOf(collected);
        this.fallbackResolver = fallbackResolver;
    }

    @Override
    public Optional<BulkResourceBinding<?, ?>> resolve(String resourceKey) {
        if (resourceKey == null || resourceKey.isBlank()) {
            return Optional.empty();
        }
        String key = resourceKey.trim();
        BulkResourceBinding<?, ?> explicit = explicitBindings.get(key);
        if (explicit != null) {
            return Optional.of(explicit);
        }
        return fallbackResolver == null ? Optional.empty() : fallbackResolver.resolve(key);
    }

    /** Returns an immutable view of all explicitly registered resource bindings. */
    public Map<String, BulkResourceBinding<?, ?>> explicitBindings() {
        return explicitBindings;
    }
}
