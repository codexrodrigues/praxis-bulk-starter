package org.praxisplatform.bulk.engine;

import java.time.Duration;
import org.praxisplatform.bulk.autoconfig.PraxisBulkProperties;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.bulk.BulkApprovalPolicy;

/**
 * Shared server-owned bulk limit clamps so runtime enforcement and projected {@code BulkExecutionContract}
 * limits never diverge.
 */
public final class BulkLimitsResolver {

    public static final int MAX_ATOMIC_TARGETS = 50;
    public static final int MAX_PER_ITEM_TARGETS = 200;
    public static final int MIN_REQUEST_BYTES = 1024;
    public static final int MAX_REQUEST_BYTES = 8 * 1024 * 1024;
    public static final long MIN_PROPOSAL_TTL_MILLIS = 1L;
    public static final long MAX_PROPOSAL_TTL_MILLIS = 900_000L;
    public static final long MAX_FOUR_EYES_PROPOSAL_TTL_MILLIS = Duration.ofHours(72).toMillis();
    public static final long MIN_UNIT_DEADLINE_MILLIS = 100L;
    public static final long MAX_UNIT_DEADLINE_MILLIS = 5_000L;

    private static final int FALLBACK_REQUEST_BYTES = 131_072;
    private static final long FALLBACK_PROPOSAL_TTL_MILLIS = Duration.ofMinutes(10).toMillis();
    private static final long FALLBACK_FOUR_EYES_PROPOSAL_TTL_MILLIS = Duration.ofHours(24).toMillis();
    private static final long FALLBACK_UNIT_DEADLINE_MILLIS = Duration.ofSeconds(5).toMillis();

    private BulkLimitsResolver() {}

    public static int maxTargets(
            PraxisBulkProperties properties,
            String operationId,
            ActionCollectionAtomicity atomicity
    ) {
        int ceiling = atomicity == ActionCollectionAtomicity.ATOMIC ? MAX_ATOMIC_TARGETS : MAX_PER_ITEM_TARGETS;
        if (properties == null) {
            return ceiling;
        }
        var override = operationId != null ? properties.getOperations().get(operationId) : null;
        int configured = (override != null && override.getMaxTargets() != null)
                ? override.getMaxTargets()
                : (atomicity == ActionCollectionAtomicity.ATOMIC
                ? properties.getAtomicMaxTargets()
                : properties.getDefaultMaxTargets());
        return Math.max(1, Math.min(ceiling, configured));
    }

    public static int maxTargets(
            PraxisBulkProperties properties,
            String operationId,
            ActionCollectionAtomicity atomicity,
            Integer actionMaxItems
    ) {
        int resolved = maxTargets(properties, operationId, atomicity);
        if (actionMaxItems != null && actionMaxItems > 0) {
            return Math.max(1, Math.min(resolved, actionMaxItems));
        }
        return resolved;
    }

    public static int maxRequestBytes(PraxisBulkProperties properties, String operationId) {
        int configured = FALLBACK_REQUEST_BYTES;
        if (properties != null) {
            var override = operationId != null ? properties.getOperations().get(operationId) : null;
            configured = (override != null && override.getMaxRequestBytes() != null)
                    ? override.getMaxRequestBytes()
                    : properties.getMaxRequestBytes();
        }
        return Math.max(MIN_REQUEST_BYTES, Math.min(MAX_REQUEST_BYTES, configured));
    }

    public static Duration proposalTtl(PraxisBulkProperties properties, String operationId) {
        Duration configured = null;
        if (properties != null) {
            var override = operationId != null ? properties.getOperations().get(operationId) : null;
            configured = (override != null && override.getProposalTtl() != null)
                    ? override.getProposalTtl()
                    : properties.getProposalTtl();
        }
        long millis = configured != null ? configured.toMillis() : FALLBACK_PROPOSAL_TTL_MILLIS;
        long clamped = Math.max(MIN_PROPOSAL_TTL_MILLIS, Math.min(MAX_PROPOSAL_TTL_MILLIS, millis));
        return Duration.ofMillis(clamped);
    }

    public static Duration proposalTtl(
            PraxisBulkProperties properties,
            String operationId,
            BulkApprovalPolicy approvalPolicy
    ) {
        if (approvalPolicy != BulkApprovalPolicy.FOUR_EYES) {
            return proposalTtl(properties, operationId);
        }
        Duration configured = null;
        if (properties != null) {
            var override = operationId != null ? properties.getOperations().get(operationId) : null;
            if (override != null && override.getFourEyesProposalTtl() != null) {
                configured = override.getFourEyesProposalTtl();
            } else if (override != null && override.getProposalTtl() != null) {
                configured = override.getProposalTtl();
            } else {
                configured = properties.getFourEyesProposalTtl();
            }
        }
        long millis = configured != null ? configured.toMillis() : FALLBACK_FOUR_EYES_PROPOSAL_TTL_MILLIS;
        long clamped = Math.max(MIN_PROPOSAL_TTL_MILLIS, Math.min(MAX_FOUR_EYES_PROPOSAL_TTL_MILLIS, millis));
        return Duration.ofMillis(clamped);
    }

    public static Duration unitDeadline(PraxisBulkProperties properties, String operationId) {
        Duration configured = null;
        if (properties != null) {
            var override = operationId != null ? properties.getOperations().get(operationId) : null;
            configured = (override != null && override.getUnitDeadline() != null)
                    ? override.getUnitDeadline()
                    : properties.getUnitDeadline();
        }
        long millis = configured != null ? configured.toMillis() : FALLBACK_UNIT_DEADLINE_MILLIS;
        long clamped = Math.max(MIN_UNIT_DEADLINE_MILLIS, Math.min(MAX_UNIT_DEADLINE_MILLIS, millis));
        return Duration.ofMillis(clamped);
    }

    public static int unitDeadlineSeconds(PraxisBulkProperties properties, String operationId) {
        long millis = unitDeadline(properties, operationId).toMillis();
        return Math.max(1, (int) Math.ceil(millis / 1000.0));
    }
}
