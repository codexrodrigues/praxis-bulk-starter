-- =============================================================================
-- Praxis Bulk Starter v2 - Core Persistence Schema (PostgreSQL)
-- 4 tabelas simples, zero PL/pgSQL, zero triggers, zero SECURITY DEFINER.
-- =============================================================================

CREATE TABLE praxis_bulk_proposal (
    proposal_id          VARCHAR(36)              NOT NULL,
    tenant_scope         VARCHAR(128)             NOT NULL,
    resource_key         VARCHAR(160)             NOT NULL,
    operation_id         VARCHAR(200)             NOT NULL,
    operation_ref_json   TEXT                     NOT NULL,
    mode                 VARCHAR(32)              NOT NULL,
    execution_mode       VARCHAR(16)              NOT NULL,
    atomicity            VARCHAR(16)              NOT NULL,
    status               VARCHAR(16)              NOT NULL,
    actor                VARCHAR(160)             NOT NULL,
    correlation_id       VARCHAR(128)             NULL,
    target_count         INTEGER                  NOT NULL,
    totals_json          TEXT                     NOT NULL,
    redacted_intent_json TEXT                     NOT NULL,
    shared_plan_json     TEXT                     NULL,
    diagnostics_json     TEXT                     NOT NULL,
    evidence_json        TEXT                     NOT NULL,
    created_at           TIMESTAMP WITH TIME ZONE NOT NULL,
    expires_at           TIMESTAMP WITH TIME ZONE NOT NULL,
    consumed_at          TIMESTAMP WITH TIME ZONE NULL,

    CONSTRAINT pk_praxis_bulk_proposal PRIMARY KEY (proposal_id),
    CONSTRAINT chk_praxis_bulk_proposal_mode
        CHECK (mode IN ('UNIFORM_UPDATE', 'PER_ITEM_UPDATE', 'DOMAIN_COMMAND')),
    CONSTRAINT chk_praxis_bulk_proposal_exec_mode
        CHECK (execution_mode IN ('SYNC', 'ASYNC')),
    CONSTRAINT chk_praxis_bulk_proposal_atomicity
        CHECK (atomicity IN ('PER_ITEM', 'ATOMIC')),
    CONSTRAINT chk_praxis_bulk_proposal_status
        CHECK (status IN ('READY', 'BLOCKED')),
    CONSTRAINT chk_praxis_bulk_proposal_window
        CHECK (expires_at > created_at),
    CONSTRAINT chk_praxis_bulk_proposal_target_count
        CHECK (target_count >= 0)
);

CREATE INDEX idx_praxis_bulk_proposal_scope
    ON praxis_bulk_proposal (tenant_scope, resource_key, proposal_id);

CREATE INDEX idx_praxis_bulk_proposal_retention
    ON praxis_bulk_proposal (consumed_at, expires_at);


CREATE TABLE praxis_bulk_proposal_item (
    proposal_id          VARCHAR(36)              NOT NULL,
    ordinal              INTEGER                  NOT NULL,
    target_wire_id       VARCHAR(255)             NOT NULL,
    target_wire_id_type  VARCHAR(16)              NOT NULL,
    observed_version     VARCHAR(255)             NULL,
    decision             VARCHAR(16)              NOT NULL,
    plan_json            TEXT                     NULL,
    facts_json           TEXT                     NULL,
    diagnostics_json     TEXT                     NOT NULL,

    CONSTRAINT pk_praxis_bulk_proposal_item PRIMARY KEY (proposal_id, ordinal),
    CONSTRAINT fk_praxis_bulk_proposal_item_proposal
        FOREIGN KEY (proposal_id) REFERENCES praxis_bulk_proposal (proposal_id) ON DELETE CASCADE,
    CONSTRAINT chk_praxis_bulk_proposal_item_ordinal CHECK (ordinal >= 0),
    CONSTRAINT chk_praxis_bulk_proposal_item_wire_type CHECK (target_wire_id_type IN ('STRING', 'INTEGER')),
    CONSTRAINT chk_praxis_bulk_proposal_item_decision CHECK (decision IN ('EXECUTABLE', 'BLOCKED'))
);

CREATE INDEX idx_praxis_bulk_proposal_item_exec
    ON praxis_bulk_proposal_item (proposal_id, decision, ordinal);


CREATE TABLE praxis_bulk_execution (
    execution_id           VARCHAR(36)              NOT NULL,
    proposal_id            VARCHAR(36)              NOT NULL,
    tenant_scope           VARCHAR(128)             NOT NULL,
    resource_key           VARCHAR(160)             NOT NULL,
    operation_id           VARCHAR(200)             NOT NULL,
    operation_ref_json     TEXT                     NOT NULL,
    idempotency_key        VARCHAR(255)             NOT NULL,
    mode                   VARCHAR(32)              NOT NULL,
    execution_mode         VARCHAR(16)              NOT NULL,
    atomicity              VARCHAR(16)              NOT NULL,
    status                 VARCHAR(32)              NOT NULL,
    actor                  VARCHAR(160)             NOT NULL,
    correlation_id         VARCHAR(128)             NULL,
    owner_instance_id      VARCHAR(128)             NULL,
    lease_expires_at       TIMESTAMP WITH TIME ZONE NULL,
    batch_job_execution_id BIGINT                   NULL,
    totals_json            TEXT                     NOT NULL,
    diagnostics_json       TEXT                     NOT NULL,
    created_at             TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at             TIMESTAMP WITH TIME ZONE NOT NULL,
    terminal_at            TIMESTAMP WITH TIME ZONE NULL,

    CONSTRAINT pk_praxis_bulk_execution PRIMARY KEY (execution_id),
    CONSTRAINT uq_praxis_bulk_execution_idempotency
        UNIQUE (tenant_scope, actor, operation_id, idempotency_key),
    CONSTRAINT uq_praxis_bulk_execution_proposal
        UNIQUE (proposal_id),
    CONSTRAINT chk_praxis_bulk_execution_mode
        CHECK (mode IN ('UNIFORM_UPDATE', 'PER_ITEM_UPDATE', 'DOMAIN_COMMAND')),
    CONSTRAINT chk_praxis_bulk_execution_exec_mode
        CHECK (execution_mode IN ('SYNC', 'ASYNC')),
    CONSTRAINT chk_praxis_bulk_execution_atomicity
        CHECK (atomicity IN ('PER_ITEM', 'ATOMIC')),
    CONSTRAINT chk_praxis_bulk_execution_status
        CHECK (status IN (
            'QUEUED', 'RUNNING', 'CANCEL_REQUESTED',
            'COMPLETED', 'COMPLETED_WITH_ERRORS',
            'CANCELLED', 'STOPPED', 'RECONCILIATION_REQUIRED'
        )),
    CONSTRAINT chk_praxis_bulk_execution_times
        CHECK (updated_at >= created_at AND (terminal_at IS NULL OR (terminal_at >= created_at AND terminal_at <= updated_at)))
);

CREATE INDEX idx_praxis_bulk_execution_scope
    ON praxis_bulk_execution (tenant_scope, resource_key, execution_id);

CREATE INDEX idx_praxis_bulk_execution_tenant_active
    ON praxis_bulk_execution (tenant_scope, status);

CREATE INDEX idx_praxis_bulk_execution_lease
    ON praxis_bulk_execution (status, lease_expires_at);

CREATE INDEX idx_praxis_bulk_execution_retention
    ON praxis_bulk_execution (terminal_at);


CREATE TABLE praxis_bulk_execution_item (
    execution_id         VARCHAR(36)              NOT NULL,
    ordinal              INTEGER                  NOT NULL,
    target_wire_id       VARCHAR(255)             NOT NULL,
    target_wire_id_type  VARCHAR(16)              NOT NULL,
    status               VARCHAR(32)              NOT NULL,
    facts_json           TEXT                     NULL,
    diagnostics_json     TEXT                     NOT NULL,
    recorded_at          TIMESTAMP WITH TIME ZONE NOT NULL,

    CONSTRAINT pk_praxis_bulk_execution_item PRIMARY KEY (execution_id, ordinal),
    CONSTRAINT fk_praxis_bulk_execution_item_execution
        FOREIGN KEY (execution_id) REFERENCES praxis_bulk_execution (execution_id) ON DELETE CASCADE,
    CONSTRAINT chk_praxis_bulk_execution_item_ordinal CHECK (ordinal >= 0),
    CONSTRAINT chk_praxis_bulk_execution_item_wire_type CHECK (target_wire_id_type IN ('STRING', 'INTEGER')),
    CONSTRAINT chk_praxis_bulk_execution_item_status
        CHECK (status IN ('CONFIRMED', 'UNCHANGED', 'DENIED', 'INVALID', 'CONFLICT', 'NOT_PROCESSED', 'UNKNOWN'))
);
