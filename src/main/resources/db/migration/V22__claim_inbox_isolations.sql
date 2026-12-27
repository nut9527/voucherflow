-- 只记录确诊的异常。申请状态和下次取件时间仍以 claim_inbox 为准，恢复后保留历史。
CREATE TABLE claim_inbox_isolations (
    claim_id CHAR(36) NOT NULL,
    reason VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    attempts BIGINT UNSIGNED NOT NULL,
    first_seen_at DATETIME(3) NOT NULL,
    last_seen_at DATETIME(3) NOT NULL,
    PRIMARY KEY (claim_id),
    CONSTRAINT fk_claim_inbox_isolation FOREIGN KEY (claim_id) REFERENCES claim_inbox(claim_id)
) ENGINE=InnoDB;

-- 活动级安全校验失败时所有实例一起退避，避免持续占满扫描窗口。
CREATE TABLE claim_inbox_pauses (
    campaign_id BIGINT NOT NULL,
    retry_at DATETIME(3) NOT NULL,
    PRIMARY KEY (campaign_id),
    CONSTRAINT fk_claim_inbox_pause FOREIGN KEY (campaign_id) REFERENCES campaigns(id)
) ENGINE=InnoDB;
