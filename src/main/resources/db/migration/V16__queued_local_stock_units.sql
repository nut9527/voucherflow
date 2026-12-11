ALTER TABLE campaigns
    ADD COLUMN claim_engine_version TINYINT UNSIGNED NOT NULL DEFAULT 1,
    ADD INDEX ix_campaign_pool_maintenance (claim_engine_version,status,end_at,id),
    ADD CONSTRAINT ck_claim_engine_version CHECK (
        claim_engine_version = 1 OR (claim_engine_version = 2
            AND claim_mode = 'QUEUED' AND fulfillment_mode = 'LOCAL'
            AND (status = 'DRAFT' OR local_ledger_version = 2))
    );

CREATE TABLE stock_unit_quotas (
    campaign_id BIGINT NOT NULL,
    bucket_no TINYINT UNSIGNED NOT NULL,
    remaining_quota INT NOT NULL,
    next_unit_no INT NOT NULL DEFAULT 1,
    PRIMARY KEY (campaign_id,bucket_no),
    CONSTRAINT fk_unit_quota_bucket FOREIGN KEY (campaign_id,bucket_no)
        REFERENCES campaign_stock_buckets(campaign_id,bucket_no),
    CONSTRAINT ck_unit_quota CHECK (remaining_quota >= 0 AND next_unit_no >= 1)
) ENGINE=InnoDB;

CREATE TABLE stock_unit_replenishments (
    campaign_id BIGINT NOT NULL,
    bucket_no TINYINT UNSIGNED NOT NULL,
    batch_id CHAR(36) NOT NULL,
    first_unit_no INT NOT NULL,
    unit_count INT NOT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (campaign_id,bucket_no,batch_id),
    UNIQUE KEY uk_unit_batch_start (campaign_id,bucket_no,first_unit_no),
    INDEX ix_unit_batch_created (campaign_id,created_at),
    CONSTRAINT fk_unit_batch_quota FOREIGN KEY (campaign_id,bucket_no)
        REFERENCES stock_unit_quotas(campaign_id,bucket_no),
    CONSTRAINT ck_unit_batch CHECK (first_unit_no >= 1 AND unit_count BETWEEN 1 AND 512)
) ENGINE=InnoDB;

CREATE TABLE stock_units (
    campaign_id BIGINT NOT NULL,
    bucket_no TINYINT UNSIGNED NOT NULL,
    unit_no INT NOT NULL,
    order_id BIGINT NULL,
    is_available TINYINT UNSIGNED AS (order_id IS NULL) STORED,
    PRIMARY KEY (campaign_id,bucket_no,unit_no),
    UNIQUE KEY uk_stock_unit_order (order_id),
    INDEX ix_stock_unit_available (campaign_id,is_available,bucket_no,unit_no),
    CONSTRAINT fk_stock_unit_quota FOREIGN KEY (campaign_id,bucket_no)
        REFERENCES stock_unit_quotas(campaign_id,bucket_no),
    CONSTRAINT fk_stock_unit_order FOREIGN KEY (order_id) REFERENCES fulfillment_orders(id),
    CONSTRAINT ck_stock_unit_no CHECK (unit_no >= 1)
) ENGINE=InnoDB;

CREATE VIEW stock_unit_bucket_totals AS
    SELECT q.campaign_id, q.bucket_no, q.remaining_quota, q.next_unit_no,
           (SELECT COUNT(*) FROM stock_units u WHERE u.campaign_id=q.campaign_id
               AND u.bucket_no=q.bucket_no AND u.is_available=1) AS available_units
    FROM stock_unit_quotas q;

CREATE OR REPLACE VIEW campaign_stock_totals AS
    SELECT b.campaign_id, SUM(b.available_stock) AS available_stock,
           SUM(b.reserved_stock) AS reserved_stock, SUM(b.issued_stock) AS issued_stock
    FROM campaign_stock_buckets b JOIN campaigns c ON c.id=b.campaign_id
    WHERE c.claim_engine_version=1 GROUP BY b.campaign_id
    UNION ALL
    SELECT u.campaign_id, SUM(u.remaining_quota+u.available_units), 0,
           SUM(u.next_unit_no-1-u.available_units)
    FROM stock_unit_bucket_totals u JOIN campaigns c ON c.id=u.campaign_id
    WHERE c.claim_engine_version=2 GROUP BY u.campaign_id;
