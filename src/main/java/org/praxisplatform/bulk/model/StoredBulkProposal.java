package org.praxisplatform.bulk.model;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.bulk.BulkApprovalPolicy;
import org.praxisplatform.uischema.bulk.BulkEvidenceReference;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposal;
import org.praxisplatform.uischema.bulk.BulkProposalStatus;
import org.praxisplatform.uischema.bulk.BulkProposalTotals;
import org.praxisplatform.uischema.command.ResourceCommandMessage;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;

/** Stored snapshot of an evaluated bulk proposal. */
public record StoredBulkProposal(
        UUID proposalId,
        String tenantScope,
        String resourceKey,
        String operationId,
        CanonicalOperationRef operationRef,
        BulkMode mode,
        BulkExecutionMode executionMode,
        ActionCollectionAtomicity atomicity,
        BulkProposalStatus status,
        String actor,
        String correlationId,
        int targetCount,
        BulkProposalTotals totals,
        JsonNode redactedIntent,
        JsonNode sharedPlan,
        List<ResourceCommandMessage> diagnostics,
        List<BulkEvidenceReference> evidence,
        Instant createdAt,
        Instant expiresAt,
        Instant consumedAt,
        BulkApprovalPolicy approvalPolicy
) {
    public StoredBulkProposal(
            UUID proposalId,
            String tenantScope,
            String resourceKey,
            String operationId,
            CanonicalOperationRef operationRef,
            BulkMode mode,
            BulkExecutionMode executionMode,
            ActionCollectionAtomicity atomicity,
            BulkProposalStatus status,
            String actor,
            String correlationId,
            int targetCount,
            BulkProposalTotals totals,
            JsonNode redactedIntent,
            JsonNode sharedPlan,
            List<ResourceCommandMessage> diagnostics,
            List<BulkEvidenceReference> evidence,
            Instant createdAt,
            Instant expiresAt,
            Instant consumedAt
    ) {
        this(
                proposalId,
                tenantScope,
                resourceKey,
                operationId,
                operationRef,
                mode,
                executionMode,
                atomicity,
                status,
                actor,
                correlationId,
                targetCount,
                totals,
                redactedIntent,
                sharedPlan,
                diagnostics,
                evidence,
                createdAt,
                expiresAt,
                consumedAt,
                BulkApprovalPolicy.SINGLE_OWNER
        );
    }

    public BulkApprovalPolicy effectiveApprovalPolicy() {
        return approvalPolicy == null ? BulkApprovalPolicy.SINGLE_OWNER : approvalPolicy;
    }

    public BulkProposal toPublicProposal() {
        return new BulkProposal(
                proposalId.toString(),
                operationRef,
                mode,
                executionMode,
                atomicity,
                status,
                createdAt,
                expiresAt,
                totals,
                redactedIntent,
                diagnostics,
                evidence,
                effectiveApprovalPolicy()
        );
    }
}
