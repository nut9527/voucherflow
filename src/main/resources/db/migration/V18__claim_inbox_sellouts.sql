-- 仅限已发布的 SQL 本地券。活动不可补库存，标记与该活动的历史待办一同保留。
CREATE TABLE claim_inbox_sellouts (
    campaign_id BIGINT NOT NULL,
    confirmed_at DATETIME(3) NOT NULL,
    PRIMARY KEY (campaign_id),
    CONSTRAINT fk_claim_inbox_sellout_campaign FOREIGN KEY (campaign_id) REFERENCES campaigns(id)
) ENGINE=InnoDB;
