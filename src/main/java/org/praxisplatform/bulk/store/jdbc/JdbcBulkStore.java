package org.praxisplatform.bulk.store.jdbc;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.praxisplatform.bulk.engine.BulkMessageResolver;
import org.praxisplatform.bulk.engine.KeysetCursorCodec;
import org.praxisplatform.bulk.model.StoredBulkExecution;
import org.praxisplatform.bulk.model.StoredBulkExecutionItem;
import org.praxisplatform.bulk.model.StoredBulkProposal;
import org.praxisplatform.bulk.model.StoredBulkProposalItem;
import org.praxisplatform.bulk.model.WireIdType;
import org.praxisplatform.bulk.spi.BulkExecutionStore;
import org.praxisplatform.bulk.spi.BulkProposalStore;
import org.praxisplatform.uischema.action.ActionCollectionAtomicity;
import org.praxisplatform.uischema.bulk.BulkApprovalPolicy;
import org.praxisplatform.uischema.bulk.BulkEvidenceReference;
import org.praxisplatform.uischema.bulk.BulkExecutionMode;
import org.praxisplatform.uischema.bulk.BulkExecutionStatus;
import org.praxisplatform.uischema.bulk.BulkExecutionTotals;
import org.praxisplatform.uischema.bulk.BulkItemStatus;
import org.praxisplatform.uischema.bulk.BulkMode;
import org.praxisplatform.uischema.bulk.BulkProposalItemResult;
import org.praxisplatform.uischema.bulk.BulkProposalStatus;
import org.praxisplatform.uischema.bulk.BulkProposalTotals;
import org.praxisplatform.uischema.command.ResourceCommandErrorCategory;
import org.praxisplatform.uischema.command.ResourceCommandMessage;
import org.praxisplatform.uischema.dto.CursorPage;
import org.praxisplatform.uischema.openapi.CanonicalOperationRef;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * JDBC implementation of both {@link BulkProposalStore} and {@link BulkExecutionStore} using four
 * normalized standard SQL tables, explicit schema qualification (for {@code schema-per-tenant}
 * compatibility), and atomic ACID idempotency/quota reservation.
 */
public class JdbcBulkStore implements BulkProposalStore, BulkExecutionStore {

    private static final TypeReference<List<ResourceCommandMessage>> DIAGNOSTIC_LIST_TYPE =
            new TypeReference<>() {};
    private static final TypeReference<List<BulkEvidenceReference>> EVIDENCE_LIST_TYPE =
            new TypeReference<>() {};

    private final NamedParameterJdbcTemplate jdbc;
    private final TransactionTemplate txTemplate;
    private final BulkSqlDialect dialect;
    private final ObjectMapper mapper;
    private final BulkMessageResolver messageResolver;

    private final String proposalTable;
    private final String proposalItemTable;
    private final String executionTable;
    private final String executionItemTable;

    public JdbcBulkStore(
            NamedParameterJdbcTemplate jdbc,
            PlatformTransactionManager transactionManager,
            BulkSqlDialect dialect,
            ObjectMapper mapper
    ) {
        this(jdbc, transactionManager, dialect, mapper, BulkMessageResolver.defaults());
    }

    public JdbcBulkStore(
            NamedParameterJdbcTemplate jdbc,
            PlatformTransactionManager transactionManager,
            BulkSqlDialect dialect,
            ObjectMapper mapper,
            BulkMessageResolver messageResolver
    ) {
        this.jdbc = Objects.requireNonNull(jdbc, "jdbc is required");
        Objects.requireNonNull(transactionManager, "transactionManager is required");
        this.txTemplate = new TransactionTemplate(transactionManager);
        this.txTemplate.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.dialect = Objects.requireNonNull(dialect, "dialect is required");
        this.mapper = Objects.requireNonNull(mapper, "mapper is required");
        this.messageResolver = messageResolver == null ? BulkMessageResolver.defaults() : messageResolver;
        this.proposalTable = dialect.table("praxis_bulk_proposal");
        this.proposalItemTable = dialect.table("praxis_bulk_proposal_item");
        this.executionTable = dialect.table("praxis_bulk_execution");
        this.executionItemTable = dialect.table("praxis_bulk_execution_item");
    }

    @Override
    public void saveProposal(StoredBulkProposal proposal, List<StoredBulkProposalItem> items) {
        txTemplate.executeWithoutResult(status -> {
            String insertProposal = "INSERT INTO " + proposalTable + " ("
                    + "proposal_id, tenant_scope, resource_key, operation_id, operation_ref_json, "
                    + "mode, execution_mode, atomicity, status, actor, correlation_id, target_count, "
                    + "totals_json, redacted_intent_json, shared_plan_json, diagnostics_json, "
                    + "evidence_json, created_at, expires_at, consumed_at, approval_policy"
                    + ") VALUES ("
                    + ":proposalId, :tenantScope, :resourceKey, :operationId, :operationRefJson, "
                    + ":mode, :executionMode, :atomicity, :status, :actor, :correlationId, :targetCount, "
                    + ":totalsJson, :redactedIntentJson, :sharedPlanJson, :diagnosticsJson, "
                    + ":evidenceJson, :createdAt, :expiresAt, :consumedAt, :approvalPolicy"
                    + ")";
            MapSqlParameterSource params = new MapSqlParameterSource()
                    .addValue("proposalId", proposal.proposalId().toString())
                    .addValue("tenantScope", proposal.tenantScope())
                    .addValue("resourceKey", proposal.resourceKey())
                    .addValue("operationId", proposal.operationId())
                    .addValue("operationRefJson", writeJson(proposal.operationRef()))
                    .addValue("mode", proposal.mode().name())
                    .addValue("executionMode", proposal.executionMode().name())
                    .addValue("atomicity", proposal.atomicity().name())
                    .addValue("status", proposal.status().name())
                    .addValue("actor", proposal.actor())
                    .addValue("correlationId", proposal.correlationId())
                    .addValue("targetCount", proposal.targetCount())
                    .addValue("totalsJson", writeJson(proposal.totals()))
                    .addValue("redactedIntentJson", writeJson(proposal.redactedIntent()))
                    .addValue("sharedPlanJson", writeJsonNullable(proposal.sharedPlan()))
                    .addValue("diagnosticsJson", writeJson(proposal.diagnostics()))
                    .addValue("evidenceJson", writeJson(proposal.evidence()))
                    .addValue("createdAt", toOffsetDateTime(proposal.createdAt()), Types.TIMESTAMP_WITH_TIMEZONE)
                    .addValue("expiresAt", toOffsetDateTime(proposal.expiresAt()), Types.TIMESTAMP_WITH_TIMEZONE)
                    .addValue("consumedAt", toOffsetDateTime(proposal.consumedAt()), Types.TIMESTAMP_WITH_TIMEZONE)
                    .addValue("approvalPolicy", proposal.effectiveApprovalPolicy().name());
            jdbc.update(insertProposal, params);

            if (items != null && !items.isEmpty()) {
                String insertItem = "INSERT INTO " + proposalItemTable + " ("
                        + "proposal_id, ordinal, target_wire_id, target_wire_id_type, observed_version, "
                        + "decision, plan_json, facts_json, diagnostics_json"
                        + ") VALUES ("
                        + ":proposalId, :ordinal, :targetWireId, :targetWireIdType, :observedVersion, "
                        + ":decision, :planJson, :factsJson, :diagnosticsJson"
                        + ")";
                MapSqlParameterSource[] batch = new MapSqlParameterSource[items.size()];
                for (int i = 0; i < items.size(); i++) {
                    StoredBulkProposalItem item = items.get(i);
                    batch[i] = new MapSqlParameterSource()
                            .addValue("proposalId", item.proposalId().toString())
                            .addValue("ordinal", item.ordinal())
                            .addValue("targetWireId", item.targetWireId())
                            .addValue("targetWireIdType", item.targetWireIdType().name())
                            .addValue("observedVersion", item.observedVersion())
                            .addValue("decision", item.decision().name())
                            .addValue("planJson", writeJsonNullable(item.plan()))
                            .addValue("factsJson", writeJsonNullable(item.facts()))
                            .addValue("diagnosticsJson", writeJson(item.diagnostics()));
                }
                jdbc.batchUpdate(insertItem, batch);
            }
        });
    }

    @Override
    public Optional<StoredBulkProposal> findProposal(String tenantScope, String resourceKey, UUID proposalId) {
        String sql = "SELECT * FROM " + proposalTable
                + " WHERE tenant_scope = :tenantScope AND resource_key = :resourceKey AND proposal_id = :proposalId";
        List<StoredBulkProposal> rows = jdbc.query(
                sql,
                new MapSqlParameterSource()
                        .addValue("tenantScope", tenantScope)
                        .addValue("resourceKey", resourceKey)
                        .addValue("proposalId", proposalId.toString()),
                (rs, rowNum) -> mapProposal(rs)
        );
        return rows.stream().findFirst();
    }

    @Override
    public CursorPage<StoredBulkProposalItem> findProposalItems(
            String tenantScope,
            String resourceKey,
            UUID proposalId,
            int size,
            Integer afterOrdinal
    ) {
        int fetchLimit = size + 1;
        String sql = "SELECT i.* FROM " + proposalItemTable + " i "
                + "JOIN " + proposalTable + " p ON p.proposal_id = i.proposal_id "
                + "WHERE p.tenant_scope = :tenantScope AND p.resource_key = :resourceKey "
                + "AND i.proposal_id = :proposalId "
                + (afterOrdinal != null ? "AND i.ordinal > :afterOrdinal " : "")
                + "ORDER BY i.ordinal ASC "
                + dialect.limitOffsetZeroClause("limit");
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("tenantScope", tenantScope)
                .addValue("resourceKey", resourceKey)
                .addValue("proposalId", proposalId.toString())
                .addValue("limit", fetchLimit);
        if (afterOrdinal != null) {
            params.addValue("afterOrdinal", afterOrdinal);
        }
        List<StoredBulkProposalItem> fetched = jdbc.query(sql, params, (rs, rowNum) -> mapProposalItem(rs));
        boolean hasMore = fetched.size() > size;
        List<StoredBulkProposalItem> pageItems = hasMore ? fetched.subList(0, size) : fetched;
        String next = (hasMore && !pageItems.isEmpty())
                ? KeysetCursorCodec.encode(pageItems.getLast().ordinal())
                : null;
        return new CursorPage<>(pageItems, next, null, size);
    }

    @Override
    public List<StoredBulkProposalItem> findProposalItemsByDecision(
            UUID proposalId,
            BulkProposalItemResult.Decision decision,
            Integer afterOrdinal,
            int limit
    ) {
        String sql = "SELECT * FROM " + proposalItemTable
                + " WHERE proposal_id = :proposalId AND decision = :decision "
                + (afterOrdinal != null ? "AND ordinal > :afterOrdinal " : "")
                + "ORDER BY ordinal ASC "
                + dialect.limitOffsetZeroClause("limit");
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("proposalId", proposalId.toString())
                .addValue("decision", decision.name())
                .addValue("limit", limit);
        if (afterOrdinal != null) {
            params.addValue("afterOrdinal", afterOrdinal);
        }
        return jdbc.query(sql, params, (rs, rowNum) -> mapProposalItem(rs));
    }

    @Override
    public void purgeProposalPlans(UUID proposalId) {
        Objects.requireNonNull(proposalId, "proposalId is required");
        txTemplate.executeWithoutResult(status -> purgeProposalPlansInCurrentTx(proposalId));
    }

    private void purgeProposalPlansInCurrentTx(UUID proposalId) {
        MapSqlParameterSource params = new MapSqlParameterSource("proposalId", proposalId.toString());
        // Always update parent table before child table to preserve a single lock order with reserveConfirmation.
        jdbc.update(
                "UPDATE " + proposalTable
                        + " SET shared_plan_json = NULL WHERE proposal_id = :proposalId AND shared_plan_json IS NOT NULL",
                params
        );
        jdbc.update(
                "UPDATE " + proposalItemTable
                        + " SET plan_json = NULL WHERE proposal_id = :proposalId AND plan_json IS NOT NULL",
                params
        );
    }

    @Override
    public int purgeExpiredProposals(Instant unconsumedCutoff, Instant consumedCutoff, int limit) {
        if (limit <= 0) {
            return 0;
        }
        Integer executed = txTemplate.execute(status -> {
            OffsetDateTime unconsumedTs = toOffsetDateTime(unconsumedCutoff);
            String selectPlanPurgeIds = "SELECT p.proposal_id FROM " + proposalTable + " p "
                    + "WHERE ((p.consumed_at IS NULL AND p.expires_at < :unconsumedCutoff) "
                    + "OR (p.consumed_at IS NOT NULL AND NOT EXISTS ("
                    + "SELECT 1 FROM " + executionTable + " e "
                    + "WHERE e.proposal_id = p.proposal_id "
                    + "AND e.status IN ('QUEUED', 'RUNNING', 'CANCEL_REQUESTED')))) "
                    + "AND (p.shared_plan_json IS NOT NULL OR EXISTS ("
                    + "SELECT 1 FROM " + proposalItemTable + " i "
                    + "WHERE i.proposal_id = p.proposal_id AND i.plan_json IS NOT NULL)) "
                    + "ORDER BY p.expires_at ASC, p.proposal_id ASC "
                    + dialect.limitOffsetZeroClause("limit")
                    + skipLockedSuffix();
            List<String> planPurgeIds = jdbc.queryForList(
                    selectPlanPurgeIds,
                    new MapSqlParameterSource()
                            .addValue("unconsumedCutoff", unconsumedTs, Types.TIMESTAMP_WITH_TIMEZONE)
                            .addValue("limit", limit),
                    String.class
            );
            if (!planPurgeIds.isEmpty()) {
                MapSqlParameterSource purgeParams = new MapSqlParameterSource("ids", planPurgeIds);
                jdbc.update(
                        "UPDATE " + proposalTable + " SET shared_plan_json = NULL "
                                + "WHERE proposal_id IN (:ids) AND shared_plan_json IS NOT NULL",
                        purgeParams
                );
                jdbc.update(
                        "UPDATE " + proposalItemTable + " SET plan_json = NULL "
                                + "WHERE proposal_id IN (:ids) AND plan_json IS NOT NULL",
                        purgeParams
                );
            }

            int totalDeleted = 0;
            String selectUnconsumed = "SELECT proposal_id FROM " + proposalTable
                    + " WHERE consumed_at IS NULL AND expires_at < :unconsumedCutoff "
                    + "ORDER BY expires_at ASC, proposal_id ASC "
                    + dialect.limitOffsetZeroClause("limit")
                    + skipLockedSuffix();
            List<String> unconsumedIds = jdbc.queryForList(
                    selectUnconsumed,
                    new MapSqlParameterSource()
                            .addValue("unconsumedCutoff", unconsumedTs, Types.TIMESTAMP_WITH_TIMEZONE)
                            .addValue("limit", limit),
                    String.class
            );
            if (!unconsumedIds.isEmpty()) {
                totalDeleted += jdbc.update(
                        "DELETE FROM " + proposalTable + " WHERE proposal_id IN (:ids)",
                        new MapSqlParameterSource("ids", unconsumedIds)
                );
            }
            int remaining = limit - totalDeleted;
            if (remaining > 0) {
                String selectConsumed = "SELECT proposal_id FROM " + proposalTable
                        + " WHERE consumed_at IS NOT NULL AND consumed_at < :consumedCutoff "
                        + "ORDER BY consumed_at ASC, proposal_id ASC "
                        + dialect.limitOffsetZeroClause("limit")
                        + skipLockedSuffix();
                List<String> consumedIds = jdbc.queryForList(
                        selectConsumed,
                        new MapSqlParameterSource()
                                .addValue("consumedCutoff", toOffsetDateTime(consumedCutoff), Types.TIMESTAMP_WITH_TIMEZONE)
                                .addValue("limit", remaining),
                        String.class
                );
                if (!consumedIds.isEmpty()) {
                    totalDeleted += jdbc.update(
                            "DELETE FROM " + proposalTable + " WHERE proposal_id IN (:ids)",
                            new MapSqlParameterSource("ids", consumedIds)
                    );
                }
            }
            return totalDeleted;
        });
        return executed == null ? 0 : executed;
    }

    @Override
    public ConfirmReservation reserveConfirmation(
            String tenantScope,
            String resourceKey,
            String operationId,
            UUID proposalId,
            String idempotencyKey,
            String actor,
            String correlationId,
            String ownerInstanceId,
            Instant leaseExpiresAt,
            int maxConcurrentPerTenant,
            int maxConcurrentGlobal,
            Instant now
    ) {
        try {
            return txTemplate.execute(status -> reserveInsideTx(
                    tenantScope,
                    resourceKey,
                    operationId,
                    proposalId,
                    idempotencyKey,
                    actor,
                    correlationId,
                    ownerInstanceId,
                    leaseExpiresAt,
                    maxConcurrentPerTenant,
                    maxConcurrentGlobal,
                    now
            ));
        } catch (DataIntegrityViolationException race) {
            // Re-resolve cleanly in a fresh transaction so PostgreSQL aborted-tx errors never leak.
            return resolveAfterRaceConflict(
                    tenantScope, resourceKey, actor, operationId, proposalId, idempotencyKey, race);
        }
    }

    private ConfirmReservation reserveInsideTx(
            String tenantScope,
            String resourceKey,
            String operationId,
            UUID proposalId,
            String idempotencyKey,
            String actor,
            String correlationId,
            String ownerInstanceId,
            Instant leaseExpiresAt,
            int maxConcurrentPerTenant,
            int maxConcurrentGlobal,
            Instant now
    ) {
        Optional<StoredBulkExecution> existingByKey =
                findByIdempotencyKey(tenantScope, actor, operationId, idempotencyKey);
        if (existingByKey.isPresent()) {
            StoredBulkExecution existing = existingByKey.get();
            if (existing.proposalId().equals(proposalId)) {
                return new ConfirmReservation.IdempotentReplay(existing);
            }
            return new ConfirmReservation.IdempotencyKeyConflict(existing.executionId(), existing.proposalId());
        }

        String lockProposalSql = "SELECT * FROM " + proposalTable
                + " WHERE tenant_scope = :tenantScope AND resource_key = :resourceKey "
                + "AND operation_id = :operationId AND proposal_id = :proposalId "
                + dialect.forUpdateClause();
        List<StoredBulkProposal> matchedProposals = jdbc.query(
                lockProposalSql,
                new MapSqlParameterSource()
                        .addValue("tenantScope", tenantScope)
                        .addValue("resourceKey", resourceKey)
                        .addValue("operationId", operationId)
                        .addValue("proposalId", proposalId.toString()),
                (rs, rowNum) -> mapProposal(rs)
        );
        if (matchedProposals.isEmpty()) {
            return new ConfirmReservation.ProposalNotFound();
        }
        StoredBulkProposal proposal = matchedProposals.getFirst();
        if (proposal.consumedAt() != null) {
            return resolveConsumedOrReplay(
                    tenantScope, actor, operationId, proposalId, idempotencyKey, proposal.consumedAt());
        }
        if (proposal.status() != BulkProposalStatus.READY) {
            return new ConfirmReservation.ProposalBlocked();
        }
        if (!proposal.expiresAt().isAfter(now)) {
            purgeProposalPlansInCurrentTx(proposalId);
            return new ConfirmReservation.ProposalExpired(proposal.expiresAt());
        }

        if (maxConcurrentGlobal > 0) {
            long activeGlobal = countActiveExecutions(null);
            if (activeGlobal >= maxConcurrentGlobal) {
                return new ConfirmReservation.ConcurrencyLimitExceeded(true, activeGlobal, maxConcurrentGlobal);
            }
        }
        if (maxConcurrentPerTenant > 0) {
            long activeTenant = countActiveExecutions(tenantScope);
            if (activeTenant >= maxConcurrentPerTenant) {
                return new ConfirmReservation.ConcurrencyLimitExceeded(false, activeTenant, maxConcurrentPerTenant);
            }
        }

        int consumed = jdbc.update(
                "UPDATE " + proposalTable + " SET consumed_at = :now WHERE proposal_id = :proposalId AND consumed_at IS NULL",
                new MapSqlParameterSource()
                        .addValue("now", toOffsetDateTime(now), Types.TIMESTAMP_WITH_TIMEZONE)
                        .addValue("proposalId", proposalId.toString())
        );
        if (consumed == 0) {
            return resolveConsumedOrReplay(tenantScope, actor, operationId, proposalId, idempotencyKey, now);
        }

        UUID executionId = UUID.randomUUID();
        BulkExecutionTotals initialTotals = new BulkExecutionTotals(
                proposal.targetCount(), proposal.targetCount(), 0, 0, 0, 0, 0, 0, 0);
        StoredBulkExecution execution = new StoredBulkExecution(
                executionId,
                proposal.proposalId(),
                tenantScope,
                resourceKey,
                operationId,
                proposal.operationRef(),
                idempotencyKey,
                proposal.mode(),
                proposal.executionMode(),
                proposal.atomicity(),
                BulkExecutionStatus.RUNNING,
                actor,
                correlationId,
                ownerInstanceId,
                leaseExpiresAt,
                null,
                initialTotals,
                List.of(),
                now,
                now,
                null,
                proposal.actor()
        );

        String insertExec = "INSERT INTO " + executionTable + " ("
                + "execution_id, proposal_id, tenant_scope, resource_key, operation_id, operation_ref_json, "
                + "idempotency_key, mode, execution_mode, atomicity, status, actor, correlation_id, "
                + "owner_instance_id, lease_expires_at, batch_job_execution_id, totals_json, diagnostics_json, "
                + "created_at, updated_at, terminal_at, proposal_actor"
                + ") VALUES ("
                + ":executionId, :proposalId, :tenantScope, :resourceKey, :operationId, :operationRefJson, "
                + ":idempotencyKey, :mode, :executionMode, :atomicity, :status, :actor, :correlationId, "
                + ":ownerInstanceId, :leaseExpiresAt, :batchJobExecutionId, :totalsJson, :diagnosticsJson, "
                + ":createdAt, :updatedAt, :terminalAt, :proposalActor"
                + ")";
        jdbc.update(
                insertExec,
                new MapSqlParameterSource()
                        .addValue("executionId", executionId.toString())
                        .addValue("proposalId", proposalId.toString())
                        .addValue("tenantScope", tenantScope)
                        .addValue("resourceKey", resourceKey)
                        .addValue("operationId", operationId)
                        .addValue("operationRefJson", writeJson(proposal.operationRef()))
                        .addValue("idempotencyKey", idempotencyKey)
                        .addValue("mode", proposal.mode().name())
                        .addValue("executionMode", proposal.executionMode().name())
                        .addValue("atomicity", proposal.atomicity().name())
                        .addValue("status", BulkExecutionStatus.RUNNING.name())
                        .addValue("actor", actor)
                        .addValue("correlationId", correlationId)
                        .addValue("ownerInstanceId", ownerInstanceId)
                        .addValue("leaseExpiresAt", toOffsetDateTime(leaseExpiresAt), Types.TIMESTAMP_WITH_TIMEZONE)
                        .addValue("batchJobExecutionId", null, Types.BIGINT)
                        .addValue("totalsJson", writeJson(initialTotals))
                        .addValue("diagnosticsJson", writeJson(List.of()))
                        .addValue("createdAt", toOffsetDateTime(now), Types.TIMESTAMP_WITH_TIMEZONE)
                        .addValue("updatedAt", toOffsetDateTime(now), Types.TIMESTAMP_WITH_TIMEZONE)
                        .addValue("terminalAt", null, Types.TIMESTAMP_WITH_TIMEZONE)
                        .addValue("proposalActor", proposal.actor())
        );
        return new ConfirmReservation.Reserved(proposal, execution);
    }

    private ConfirmReservation resolveAfterRaceConflict(
            String tenantScope,
            String resourceKey,
            String actor,
            String operationId,
            UUID proposalId,
            String idempotencyKey,
            DataIntegrityViolationException race
    ) {
        return txTemplate.execute(status -> {
            Optional<StoredBulkExecution> existingByKey =
                    findByIdempotencyKey(tenantScope, actor, operationId, idempotencyKey);
            if (existingByKey.isPresent()) {
                StoredBulkExecution existing = existingByKey.get();
                return existing.proposalId().equals(proposalId)
                        ? new ConfirmReservation.IdempotentReplay(existing)
                        : new ConfirmReservation.IdempotencyKeyConflict(existing.executionId(), existing.proposalId());
            }
            Optional<StoredBulkProposal> proposal = findProposal(tenantScope, resourceKey, proposalId);
            if (proposal.isEmpty()) {
                return new ConfirmReservation.ProposalNotFound();
            }
            Instant consumedAt = proposal.get().consumedAt();
            if (consumedAt != null) {
                return new ConfirmReservation.ProposalAlreadyConsumed(consumedAt);
            }
            throw race;
        });
    }

    private ConfirmReservation resolveConsumedOrReplay(
            String tenantScope,
            String actor,
            String operationId,
            UUID proposalId,
            String idempotencyKey,
            Instant consumedAt
    ) {
        Optional<StoredBulkExecution> existingByKey =
                findByIdempotencyKey(tenantScope, actor, operationId, idempotencyKey);
        if (existingByKey.isPresent()) {
            StoredBulkExecution existing = existingByKey.get();
            return existing.proposalId().equals(proposalId)
                    ? new ConfirmReservation.IdempotentReplay(existing)
                    : new ConfirmReservation.IdempotencyKeyConflict(existing.executionId(), existing.proposalId());
        }
        return new ConfirmReservation.ProposalAlreadyConsumed(consumedAt);
    }

    private Optional<StoredBulkExecution> findByIdempotencyKey(
            String tenantScope,
            String actor,
            String operationId,
            String idempotencyKey
    ) {
        String sql = "SELECT * FROM " + executionTable
                + " WHERE tenant_scope = :tenantScope AND actor = :actor AND operation_id = :operationId "
                + "AND idempotency_key = :idempotencyKey";
        List<StoredBulkExecution> rows = jdbc.query(
                sql,
                new MapSqlParameterSource()
                        .addValue("tenantScope", tenantScope)
                        .addValue("actor", actor)
                        .addValue("operationId", operationId)
                        .addValue("idempotencyKey", idempotencyKey),
                (rs, rowNum) -> mapExecution(rs)
        );
        return rows.stream().findFirst();
    }

    @Override
    public long countActiveExecutions(String tenantScope) {
        String sql = "SELECT COUNT(*) FROM " + executionTable
                + " WHERE status IN ('QUEUED', 'RUNNING', 'CANCEL_REQUESTED')"
                + (tenantScope != null ? " AND tenant_scope = :tenantScope" : "");
        MapSqlParameterSource params = new MapSqlParameterSource();
        if (tenantScope != null) {
            params.addValue("tenantScope", tenantScope);
        }
        Long count = jdbc.queryForObject(sql, params, Long.class);
        return count == null ? 0L : count;
    }

    @Override
    public void recordItemResult(UUID executionId, StoredBulkExecutionItem item) {
        appendItemResults(executionId, List.of(item));
    }

    @Override
    public void appendItemResults(UUID executionId, List<StoredBulkExecutionItem> items) {
        if (items == null || items.isEmpty()) {
            return;
        }
        txTemplate.executeWithoutResult(status -> {
            String sql = "INSERT INTO " + executionItemTable + " ("
                    + "execution_id, ordinal, target_wire_id, target_wire_id_type, "
                    + "status, facts_json, diagnostics_json, recorded_at, created_wire_id"
                    + ") VALUES ("
                    + ":executionId, :ordinal, :targetWireId, :targetWireIdType, "
                    + ":status, :factsJson, :diagnosticsJson, :recordedAt, :createdWireId"
                    + ")";
            MapSqlParameterSource[] batch = new MapSqlParameterSource[items.size()];
            for (int i = 0; i < items.size(); i++) {
                StoredBulkExecutionItem item = items.get(i);
                batch[i] = new MapSqlParameterSource()
                        .addValue("executionId", executionId.toString())
                        .addValue("ordinal", item.ordinal())
                        .addValue("targetWireId", item.targetWireId())
                        .addValue("targetWireIdType", item.targetWireIdType().name())
                        .addValue("status", item.status().name())
                        .addValue("factsJson", writeJsonNullable(item.facts()))
                        .addValue("diagnosticsJson", writeJson(item.diagnostics()))
                        .addValue("recordedAt", toOffsetDateTime(item.recordedAt()), Types.TIMESTAMP_WITH_TIMEZONE)
                        .addValue("createdWireId", item.createdWireId());
            }
            jdbc.batchUpdate(sql, batch);
        });
    }

    @Override
    public boolean updateExecution(
            UUID executionId,
            BulkExecutionStatus status,
            BulkExecutionTotals totals,
            List<ResourceCommandMessage> diagnostics,
            Long batchJobExecutionId,
            Instant leaseExpiresAt,
            Instant updatedAt,
            Instant terminalAt
    ) {
        Boolean updated = txTemplate.execute(txStatus -> {
            String terminalExpr = terminalAt == null
                    ? "NULL"
                    : "CASE WHEN :terminalAt < created_at THEN created_at ELSE :terminalAt END";
            String sql = "UPDATE " + executionTable + " SET "
                    + "status = :status, totals_json = :totalsJson, diagnostics_json = :diagnosticsJson, "
                    + "batch_job_execution_id = :batchJobExecutionId, lease_expires_at = :leaseExpiresAt, "
                    + "updated_at = CASE WHEN :updatedAt < created_at THEN created_at ELSE :updatedAt END, "
                    + "terminal_at = " + terminalExpr + " "
                    + "WHERE execution_id = :executionId "
                    + "AND status IN ('QUEUED', 'RUNNING', 'CANCEL_REQUESTED')";
            MapSqlParameterSource params = new MapSqlParameterSource()
                    .addValue("status", status.name())
                    .addValue("totalsJson", writeJson(totals))
                    .addValue("diagnosticsJson", writeJson(diagnostics == null ? List.of() : diagnostics))
                    .addValue("batchJobExecutionId", batchJobExecutionId, Types.BIGINT)
                    .addValue("leaseExpiresAt", toOffsetDateTime(leaseExpiresAt), Types.TIMESTAMP_WITH_TIMEZONE)
                    .addValue("updatedAt", toOffsetDateTime(updatedAt), Types.TIMESTAMP_WITH_TIMEZONE)
                    .addValue("executionId", executionId.toString());
            if (terminalAt != null) {
                params.addValue("terminalAt", toOffsetDateTime(terminalAt), Types.TIMESTAMP_WITH_TIMEZONE);
            }
            return jdbc.update(sql, params) > 0;
        });
        return Boolean.TRUE.equals(updated);
    }

    @Override
    public boolean syncReconciliationTotals(
            UUID executionId,
            BulkExecutionTotals totals,
            Instant updatedAt
    ) {
        Boolean updated = txTemplate.execute(txStatus -> jdbc.update(
                "UPDATE " + executionTable + " SET totals_json = :totalsJson, "
                        + "updated_at = CASE WHEN :updatedAt < created_at THEN created_at ELSE :updatedAt END "
                        + "WHERE execution_id = :executionId AND status = 'RECONCILIATION_REQUIRED'",
                new MapSqlParameterSource()
                        .addValue("totalsJson", writeJson(totals))
                        .addValue("updatedAt", toOffsetDateTime(updatedAt), Types.TIMESTAMP_WITH_TIMEZONE)
                        .addValue("executionId", executionId.toString())
        ) > 0);
        return Boolean.TRUE.equals(updated);
    }

    @Override
    public Optional<StoredBulkExecution> findExecution(String tenantScope, String resourceKey, UUID executionId) {
        String sql = "SELECT * FROM " + executionTable
                + " WHERE tenant_scope = :tenantScope AND resource_key = :resourceKey AND execution_id = :executionId";
        List<StoredBulkExecution> rows = jdbc.query(
                sql,
                new MapSqlParameterSource()
                        .addValue("tenantScope", tenantScope)
                        .addValue("resourceKey", resourceKey)
                        .addValue("executionId", executionId.toString()),
                (rs, rowNum) -> mapExecution(rs)
        );
        return rows.stream().findFirst();
    }

    @Override
    public boolean isCancelRequested(UUID executionId) {
        String sql = "SELECT status FROM " + executionTable + " WHERE execution_id = :executionId";
        List<String> statuses = jdbc.queryForList(
                sql,
                new MapSqlParameterSource("executionId", executionId.toString()),
                String.class
        );
        return !statuses.isEmpty() && BulkExecutionStatus.CANCEL_REQUESTED.name().equals(statuses.getFirst());
    }

    @Override
    public CursorPage<StoredBulkExecutionItem> findExecutionItems(
            String tenantScope,
            String resourceKey,
            UUID executionId,
            int size,
            Integer afterOrdinal
    ) {
        int fetchLimit = size + 1;
        String sql = "SELECT i.* FROM " + executionItemTable + " i "
                + "JOIN " + executionTable + " e ON e.execution_id = i.execution_id "
                + "WHERE e.tenant_scope = :tenantScope AND e.resource_key = :resourceKey "
                + "AND i.execution_id = :executionId "
                + (afterOrdinal != null ? "AND i.ordinal > :afterOrdinal " : "")
                + "ORDER BY i.ordinal ASC "
                + dialect.limitOffsetZeroClause("limit");
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("tenantScope", tenantScope)
                .addValue("resourceKey", resourceKey)
                .addValue("executionId", executionId.toString())
                .addValue("limit", fetchLimit);
        if (afterOrdinal != null) {
            params.addValue("afterOrdinal", afterOrdinal);
        }
        List<StoredBulkExecutionItem> fetched = jdbc.query(sql, params, (rs, rowNum) -> mapExecutionItem(rs));
        boolean hasMore = fetched.size() > size;
        List<StoredBulkExecutionItem> pageItems = hasMore ? fetched.subList(0, size) : fetched;
        String next = (hasMore && !pageItems.isEmpty())
                ? KeysetCursorCodec.encode(pageItems.getLast().ordinal())
                : null;
        return new CursorPage<>(pageItems, next, null, size);
    }

    @Override
    public boolean markCancelRequested(String tenantScope, String resourceKey, UUID executionId, Instant now) {
        Integer updated = txTemplate.execute(status -> jdbc.update(
                "UPDATE " + executionTable + " SET status = 'CANCEL_REQUESTED', "
                        + "updated_at = CASE WHEN :now < created_at THEN created_at ELSE :now END "
                        + "WHERE tenant_scope = :tenantScope AND resource_key = :resourceKey "
                        + "AND execution_id = :executionId AND status IN ('QUEUED', 'RUNNING')",
                new MapSqlParameterSource()
                        .addValue("now", toOffsetDateTime(now), Types.TIMESTAMP_WITH_TIMEZONE)
                        .addValue("tenantScope", tenantScope)
                        .addValue("resourceKey", resourceKey)
                        .addValue("executionId", executionId.toString())
        ));
        return updated != null && updated > 0;
    }

    @Override
    public boolean renewLease(
            UUID executionId,
            String ownerInstanceId,
            Instant leaseExpiresAt,
            Instant updatedAt
    ) {
        if (ownerInstanceId == null || ownerInstanceId.isBlank()) {
            return false;
        }
        Integer updated = txTemplate.execute(status -> jdbc.update(
                "UPDATE " + executionTable + " SET lease_expires_at = :leaseExpiresAt, "
                        + "updated_at = CASE WHEN :updatedAt < created_at THEN created_at ELSE :updatedAt END "
                        + "WHERE execution_id = :executionId "
                        + "AND owner_instance_id = :ownerInstanceId "
                        + "AND status IN ('QUEUED', 'RUNNING', 'CANCEL_REQUESTED')",
                new MapSqlParameterSource()
                        .addValue("leaseExpiresAt", toOffsetDateTime(leaseExpiresAt), Types.TIMESTAMP_WITH_TIMEZONE)
                        .addValue("updatedAt", toOffsetDateTime(updatedAt), Types.TIMESTAMP_WITH_TIMEZONE)
                        .addValue("executionId", executionId.toString())
                        .addValue("ownerInstanceId", ownerInstanceId)
        ));
        return updated != null && updated > 0;
    }

    @Override
    public int reconcileExpiredLeases(Instant leaseCutoff, Instant now, int limit) {
        if (limit <= 0) {
            return 0;
        }
        Integer updated = txTemplate.execute(status -> {
            String selectRows = "SELECT execution_id, totals_json FROM " + executionTable
                    + " WHERE status IN ('RUNNING', 'CANCEL_REQUESTED') "
                    + "AND lease_expires_at IS NOT NULL AND lease_expires_at < :leaseCutoff "
                    + "ORDER BY execution_id ASC "
                    + dialect.limitOffsetZeroClause("limit")
                    + skipLockedSuffix();
            List<Map.Entry<String, String>> rows = jdbc.query(
                    selectRows,
                    new MapSqlParameterSource()
                            .addValue("leaseCutoff", toOffsetDateTime(leaseCutoff), Types.TIMESTAMP_WITH_TIMEZONE)
                            .addValue("limit", limit),
                    (rs, rowNum) -> Map.entry(rs.getString("execution_id"), rs.getString("totals_json"))
            );
            if (rows.isEmpty()) {
                return 0;
            }
            String diagJson = writeJson(List.of(new ResourceCommandMessage(
                    ResourceCommandErrorCategory.UNAVAILABLE,
                    "BULK_LEASE_EXPIRED",
                    messageResolver.resolve(
                            "praxis.bulk.execution.lease.expired",
                            "Execution worker lease expired before completion; reconciliation required."),
                    null,
                    Map.of()
            )));
            String updateSql = "UPDATE " + executionTable + " SET status = 'RECONCILIATION_REQUIRED', "
                    + "lease_expires_at = NULL, totals_json = :totalsJson, "
                    + "updated_at = CASE WHEN :now < created_at THEN created_at ELSE :now END, "
                    + "diagnostics_json = :diagJson "
                    + "WHERE execution_id = :executionId AND status IN ('RUNNING', 'CANCEL_REQUESTED')";
            List<String> ids = rows.stream().map(Map.Entry::getKey).toList();
            Map<String, Map<BulkItemStatus, Long>> countsByExecution = loadItemStatusCounts(ids);
            MapSqlParameterSource[] batchParams = new MapSqlParameterSource[rows.size()];
            OffsetDateTime nowTs = toOffsetDateTime(now);
            for (int i = 0; i < rows.size(); i++) {
                var row = rows.get(i);
                BulkExecutionTotals reconciledTotals = reconcileTotalsFromItems(
                        row.getValue(), countsByExecution.get(row.getKey()));
                batchParams[i] = new MapSqlParameterSource()
                        .addValue("totalsJson", writeJson(reconciledTotals))
                        .addValue("now", nowTs, Types.TIMESTAMP_WITH_TIMEZONE)
                        .addValue("diagJson", diagJson)
                        .addValue("executionId", row.getKey());
            }
            int[] updateCounts = jdbc.batchUpdate(updateSql, batchParams);
            int reconciledCount = 0;
            for (int updatedRow : updateCounts) {
                if (updatedRow > 0) {
                    reconciledCount += updatedRow;
                } else if (updatedRow == Statement.SUCCESS_NO_INFO) {
                    reconciledCount++;
                }
            }
            return reconciledCount;
        });
        return updated == null ? 0 : updated;
    }

    private Map<String, Map<BulkItemStatus, Long>> loadItemStatusCounts(List<String> executionIds) {
        Map<String, Map<BulkItemStatus, Long>> byExecution = new HashMap<>();
        if (executionIds.isEmpty()) {
            return byExecution;
        }
        String sql = "SELECT execution_id, status, COUNT(*) AS cnt FROM " + executionItemTable
                + " WHERE execution_id IN (:ids) GROUP BY execution_id, status";
        jdbc.query(
                sql,
                new MapSqlParameterSource("ids", executionIds),
                rs -> {
                    String executionId = rs.getString("execution_id");
                    BulkItemStatus itemStatus = BulkItemStatus.valueOf(rs.getString("status"));
                    long count = rs.getLong("cnt");
                    byExecution.computeIfAbsent(executionId, ignored -> new EnumMap<>(BulkItemStatus.class))
                            .merge(itemStatus, count, Long::sum);
                }
        );
        return byExecution;
    }

    private BulkExecutionTotals reconcileTotalsFromItems(
            String existingTotalsJson,
            Map<BulkItemStatus, Long> counts
    ) {
        BulkExecutionTotals existing = readJson(existingTotalsJson, BulkExecutionTotals.class);
        if (counts == null || counts.isEmpty()) {
            return existing;
        }
        long confirmed = counts.getOrDefault(BulkItemStatus.CONFIRMED, 0L);
        long unchanged = counts.getOrDefault(BulkItemStatus.UNCHANGED, 0L);
        long denied = counts.getOrDefault(BulkItemStatus.DENIED, 0L);
        long invalid = counts.getOrDefault(BulkItemStatus.INVALID, 0L);
        long conflict = counts.getOrDefault(BulkItemStatus.CONFLICT, 0L);
        long notProcessed = counts.getOrDefault(BulkItemStatus.NOT_PROCESSED, 0L);
        long unknown = counts.getOrDefault(BulkItemStatus.UNKNOWN, 0L);
        long processed = confirmed + unchanged + denied + invalid + conflict + notProcessed + unknown;
        long targetCount = Math.max(existing.targetCount(), processed);
        long pending = Math.max(0L, targetCount - processed);
        return new BulkExecutionTotals(
                targetCount, pending, confirmed, unchanged, denied, invalid, conflict, notProcessed, unknown);
    }

    @Override
    public int purgeTerminated(Instant terminalCutoff, int limit) {
        if (limit <= 0) {
            return 0;
        }
        Integer deleted = txTemplate.execute(status -> {
            String selectIds = "SELECT execution_id FROM " + executionTable
                    + " WHERE terminal_at IS NOT NULL AND terminal_at < :terminalCutoff "
                    + "ORDER BY execution_id ASC "
                    + dialect.limitOffsetZeroClause("limit")
                    + skipLockedSuffix();
            List<String> ids = jdbc.queryForList(
                    selectIds,
                    new MapSqlParameterSource()
                            .addValue("terminalCutoff", toOffsetDateTime(terminalCutoff), Types.TIMESTAMP_WITH_TIMEZONE)
                            .addValue("limit", limit),
                    String.class
            );
            if (ids.isEmpty()) {
                return 0;
            }
            return jdbc.update(
                    "DELETE FROM " + executionTable + " WHERE execution_id IN (:ids)",
                    new MapSqlParameterSource("ids", ids)
            );
        });
        return deleted == null ? 0 : deleted;
    }

    @Override
    public int purgeStaleReconciliations(Instant reconciliationCutoff, int limit) {
        if (limit <= 0) {
            return 0;
        }
        Integer deleted = txTemplate.execute(status -> {
            String selectIds = "SELECT execution_id FROM " + executionTable
                    + " WHERE status = 'RECONCILIATION_REQUIRED' AND updated_at < :cutoff "
                    + "ORDER BY execution_id ASC "
                    + dialect.limitOffsetZeroClause("limit")
                    + skipLockedSuffix();
            List<String> ids = jdbc.queryForList(
                    selectIds,
                    new MapSqlParameterSource()
                            .addValue("cutoff", toOffsetDateTime(reconciliationCutoff), Types.TIMESTAMP_WITH_TIMEZONE)
                            .addValue("limit", limit),
                    String.class
            );
            if (ids.isEmpty()) {
                return 0;
            }
            return jdbc.update(
                    "DELETE FROM " + executionTable + " WHERE execution_id IN (:ids)",
                    new MapSqlParameterSource("ids", ids)
            );
        });
        return deleted == null ? 0 : deleted;
    }

    private String skipLockedSuffix() {
        String clause = dialect.forUpdateSkipLockedClause();
        return clause.isEmpty() ? "" : " " + clause;
    }

    private StoredBulkProposal mapProposal(ResultSet rs) throws SQLException {
        String rawPolicy = rs.getString("approval_policy");
        BulkApprovalPolicy approvalPolicy = (rawPolicy == null || rawPolicy.isBlank())
                ? BulkApprovalPolicy.SINGLE_OWNER
                : BulkApprovalPolicy.valueOf(rawPolicy);
        return new StoredBulkProposal(
                UUID.fromString(rs.getString("proposal_id")),
                rs.getString("tenant_scope"),
                rs.getString("resource_key"),
                rs.getString("operation_id"),
                readJson(rs.getString("operation_ref_json"), CanonicalOperationRef.class),
                BulkMode.valueOf(rs.getString("mode")),
                BulkExecutionMode.valueOf(rs.getString("execution_mode")),
                ActionCollectionAtomicity.valueOf(rs.getString("atomicity")),
                BulkProposalStatus.valueOf(rs.getString("status")),
                rs.getString("actor"),
                rs.getString("correlation_id"),
                rs.getInt("target_count"),
                readJson(rs.getString("totals_json"), BulkProposalTotals.class),
                readTree(rs.getString("redacted_intent_json")),
                readTreeNullable(rs.getString("shared_plan_json")),
                readJson(rs.getString("diagnostics_json"), DIAGNOSTIC_LIST_TYPE),
                readJson(rs.getString("evidence_json"), EVIDENCE_LIST_TYPE),
                getInstant(rs, "created_at"),
                getInstant(rs, "expires_at"),
                getInstantNullable(rs, "consumed_at"),
                approvalPolicy
        );
    }

    private StoredBulkProposalItem mapProposalItem(ResultSet rs) throws SQLException {
        return new StoredBulkProposalItem(
                UUID.fromString(rs.getString("proposal_id")),
                rs.getInt("ordinal"),
                rs.getString("target_wire_id"),
                WireIdType.valueOf(rs.getString("target_wire_id_type")),
                rs.getString("observed_version"),
                BulkProposalItemResult.Decision.valueOf(rs.getString("decision")),
                readTreeNullable(rs.getString("plan_json")),
                readTreeNullable(rs.getString("facts_json")),
                readJson(rs.getString("diagnostics_json"), DIAGNOSTIC_LIST_TYPE)
        );
    }

    private StoredBulkExecution mapExecution(ResultSet rs) throws SQLException {
        long rawBatchId = rs.getLong("batch_job_execution_id");
        Long batchJobId = rs.wasNull() ? null : rawBatchId;
        String actor = rs.getString("actor");
        String proposalActor = rs.getString("proposal_actor");
        return new StoredBulkExecution(
                UUID.fromString(rs.getString("execution_id")),
                UUID.fromString(rs.getString("proposal_id")),
                rs.getString("tenant_scope"),
                rs.getString("resource_key"),
                rs.getString("operation_id"),
                readJson(rs.getString("operation_ref_json"), CanonicalOperationRef.class),
                rs.getString("idempotency_key"),
                BulkMode.valueOf(rs.getString("mode")),
                BulkExecutionMode.valueOf(rs.getString("execution_mode")),
                ActionCollectionAtomicity.valueOf(rs.getString("atomicity")),
                BulkExecutionStatus.valueOf(rs.getString("status")),
                actor,
                rs.getString("correlation_id"),
                rs.getString("owner_instance_id"),
                getInstantNullable(rs, "lease_expires_at"),
                batchJobId,
                readJson(rs.getString("totals_json"), BulkExecutionTotals.class),
                readJson(rs.getString("diagnostics_json"), DIAGNOSTIC_LIST_TYPE),
                getInstant(rs, "created_at"),
                getInstant(rs, "updated_at"),
                getInstantNullable(rs, "terminal_at"),
                proposalActor
        );
    }

    private StoredBulkExecutionItem mapExecutionItem(ResultSet rs) throws SQLException {
        return new StoredBulkExecutionItem(
                UUID.fromString(rs.getString("execution_id")),
                rs.getInt("ordinal"),
                rs.getString("target_wire_id"),
                WireIdType.valueOf(rs.getString("target_wire_id_type")),
                BulkItemStatus.valueOf(rs.getString("status")),
                readTreeNullable(rs.getString("facts_json")),
                readJson(rs.getString("diagnostics_json"), DIAGNOSTIC_LIST_TYPE),
                getInstant(rs, "recorded_at"),
                rs.getString("created_wire_id")
        );
    }

    private static OffsetDateTime toOffsetDateTime(Instant instant) {
        return instant == null ? null : OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }

    private static Instant getInstant(ResultSet rs, String col) throws SQLException {
        Instant instant = getInstantNullable(rs, col);
        if (instant == null) {
            throw new IllegalStateException("Required timestamp column is null: " + col);
        }
        return instant;
    }

    private static Instant getInstantNullable(ResultSet rs, String col) throws SQLException {
        Object value = rs.getObject(col);
        if (value == null) {
            return null;
        }
        if (value instanceof OffsetDateTime odt) {
            return odt.toInstant();
        }
        if (value instanceof Timestamp ts) {
            return ts.toInstant();
        }
        if (value instanceof Instant instant) {
            return instant;
        }
        return OffsetDateTime.parse(value.toString()).toInstant();
    }

    private String writeJson(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to serialize bulk JSON payload", ex);
        }
    }

    private String writeJsonNullable(Object value) {
        return value == null ? null : writeJson(value);
    }

    private <T> T readJson(String raw, Class<T> type) {
        try {
            return mapper.readValue(raw, type);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to deserialize bulk JSON payload as " + type.getSimpleName(), ex);
        }
    }

    private <T> T readJson(String raw, TypeReference<T> type) {
        try {
            return mapper.readValue(raw, type);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to deserialize bulk JSON collection", ex);
        }
    }

    private JsonNode readTree(String raw) {
        try {
            return mapper.readTree(raw);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to parse bulk JSON node", ex);
        }
    }

    private JsonNode readTreeNullable(String raw) {
        return raw == null ? null : readTree(raw);
    }
}
