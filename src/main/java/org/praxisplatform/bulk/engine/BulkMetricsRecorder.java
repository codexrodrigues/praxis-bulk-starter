package org.praxisplatform.bulk.engine;

import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkExecutionStatus;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposalStatus;

/** Optional metrics sink so core classes do not hard-require Micrometer at runtime. */
public interface BulkMetricsRecorder {

    BulkMetricsRecorder NOOP = new BulkMetricsRecorder() {};

    default void recordEvaluation(
            String resourceKey,
            BulkMode mode,
            BulkProposalStatus status,
            int targetCount,
            long durationNanos
    ) {}

    default void recordExecution(
            String resourceKey,
            BulkMode mode,
            BulkExecutionMode executionMode,
            ActionCollectionAtomicity atomicity,
            BulkExecutionStatus status,
            long targetCount,
            long durationNanos
    ) {}
}
