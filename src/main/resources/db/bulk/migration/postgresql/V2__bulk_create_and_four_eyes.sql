-- =============================================================================
-- Praxis Bulk Starter - Bulk Create & Four-Eyes Governance (PostgreSQL)
-- =============================================================================

ALTER TABLE praxis_bulk_proposal
    DROP CONSTRAINT chk_praxis_bulk_proposal_mode;

ALTER TABLE praxis_bulk_proposal
    ADD CONSTRAINT chk_praxis_bulk_proposal_mode
        CHECK (mode IN ('UNIFORM_UPDATE', 'PER_ITEM_UPDATE', 'DOMAIN_COMMAND', 'BULK_CREATE'));

ALTER TABLE praxis_bulk_proposal
    ADD COLUMN approval_policy VARCHAR(32) NULL;

ALTER TABLE praxis_bulk_proposal
    ADD CONSTRAINT chk_praxis_bulk_proposal_approval_policy
        CHECK (approval_policy IS NULL OR approval_policy IN ('SINGLE_OWNER', 'FOUR_EYES'));

ALTER TABLE praxis_bulk_execution
    DROP CONSTRAINT chk_praxis_bulk_execution_mode;

ALTER TABLE praxis_bulk_execution
    ADD CONSTRAINT chk_praxis_bulk_execution_mode
        CHECK (mode IN ('UNIFORM_UPDATE', 'PER_ITEM_UPDATE', 'DOMAIN_COMMAND', 'BULK_CREATE'));

ALTER TABLE praxis_bulk_execution
    ADD COLUMN proposal_actor VARCHAR(160) NULL;

ALTER TABLE praxis_bulk_execution_item
    ADD COLUMN created_wire_id VARCHAR(255) NULL;
