ALTER TABLE campaigns
    ADD COLUMN claim_dispatch VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'BROKER',
    ADD CONSTRAINT ck_campaign_claim_dispatch CHECK (
        claim_dispatch = 'BROKER' OR (claim_dispatch = 'SQL_INBOX' AND claim_mode = 'QUEUED'
            AND fulfillment_mode = 'LOCAL' AND claim_engine_version = 2)
    );

CREATE TABLE claim_inbox_slots (
    campaign_id BIGINT NOT NULL,
    slot_id SMALLINT UNSIGNED NOT NULL,
    occupied BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (campaign_id,slot_id),
    INDEX ix_claim_inbox_free_slots (campaign_id,occupied,slot_id),
    CONSTRAINT fk_claim_inbox_slot_campaign FOREIGN KEY (campaign_id) REFERENCES campaigns(id),
    CONSTRAINT ck_claim_inbox_slot CHECK (slot_id > 0 AND occupied IN (FALSE,TRUE))
) ENGINE=InnoDB;

CREATE TABLE claim_inbox (
    claim_id CHAR(36) NOT NULL,
    campaign_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    slot_id SMALLINT UNSIGNED NOT NULL,
    accepted_at DATETIME(3) NOT NULL,
    status VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    available_at DATETIME(3) NOT NULL,
    active_slot_id SMALLINT UNSIGNED AS (IF(status = 'PENDING', slot_id, NULL)) STORED,
    PRIMARY KEY (claim_id),
    UNIQUE KEY uk_claim_inbox_campaign_user (campaign_id,user_id),
    UNIQUE KEY uk_claim_inbox_active_slot (campaign_id,active_slot_id),
    INDEX ix_claim_inbox_campaign_due (campaign_id,status,available_at,claim_id),
    INDEX ix_claim_inbox_due (status,available_at,campaign_id,claim_id),
    CONSTRAINT fk_claim_inbox_slot FOREIGN KEY (campaign_id,slot_id) REFERENCES claim_inbox_slots(campaign_id,slot_id),
    CONSTRAINT ck_claim_inbox_status CHECK (status IN ('PENDING','DONE'))
) ENGINE=InnoDB;
