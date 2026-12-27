-- 发送意向不能证明 Broker 已经收件。确认只在收到 ACK 后记录，消费决定只认 claim_results。
CREATE TABLE broker_claim_admissions (
    claim_id CHAR(36) NOT NULL,
    campaign_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    engine_version INT NOT NULL,
    submitted_at DATETIME(3) NOT NULL,
    confirmed_at DATETIME(3),
    sending_token CHAR(36),
    sending_until DATETIME(3),
    PRIMARY KEY (claim_id),
    UNIQUE KEY uk_broker_admission_owner (campaign_id,user_id),
    INDEX ix_broker_admission_confirmed (confirmed_at,claim_id),
    CONSTRAINT ck_broker_admission_engine CHECK (engine_version IN (1,2)),
    CONSTRAINT ck_broker_admission_lease CHECK (
        (sending_token IS NULL AND sending_until IS NULL) OR
        (sending_token IS NOT NULL AND sending_until IS NOT NULL AND confirmed_at IS NULL)
    )
) ENGINE=InnoDB;
