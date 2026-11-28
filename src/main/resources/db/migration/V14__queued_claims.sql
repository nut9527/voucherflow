ALTER TABLE campaigns ADD COLUMN claim_mode VARCHAR(8) NOT NULL DEFAULT 'DIRECT',
    ADD CONSTRAINT ck_campaign_claim_mode CHECK (claim_mode IN ('DIRECT','QUEUED'));

CREATE TABLE claim_results (
    claim_id CHAR(36) NOT NULL,
    campaign_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    order_id BIGINT,
    rejection VARCHAR(40),
    decided_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (campaign_id,user_id),
    UNIQUE KEY uk_claim_id (claim_id),
    UNIQUE KEY uk_claim_result_order (order_id),
    CONSTRAINT fk_claim_result_order FOREIGN KEY (order_id) REFERENCES fulfillment_orders(id),
    CONSTRAINT ck_claim_decision CHECK (order_id IS NULL OR rejection IS NULL)
) ENGINE=InnoDB;
