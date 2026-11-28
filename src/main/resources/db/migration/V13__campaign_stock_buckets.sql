CREATE TABLE campaign_stock_buckets (
    campaign_id BIGINT NOT NULL,
    bucket_no TINYINT UNSIGNED NOT NULL,
    capacity INT NOT NULL,
    available_stock INT NOT NULL,
    reserved_stock INT NOT NULL DEFAULT 0,
    issued_stock INT NOT NULL DEFAULT 0,
    PRIMARY KEY (campaign_id, bucket_no),
    CONSTRAINT fk_bucket_campaign FOREIGN KEY (campaign_id) REFERENCES campaigns(id),
    CONSTRAINT ck_bucket_stock_nonnegative CHECK (available_stock >= 0 AND reserved_stock >= 0 AND issued_stock >= 0),
    CONSTRAINT ck_bucket_stock_sum CHECK (capacity = available_stock + reserved_stock + issued_stock)
) ENGINE=InnoDB;

-- 已有活动和历史订单共用零号桶。新活动在发布时分配预设桶数。
INSERT INTO campaign_stock_buckets(campaign_id,bucket_no,capacity,available_stock,reserved_stock,issued_stock)
SELECT c.id,0,c.total_stock,c.available_stock,c.reserved_stock,c.issued_stock
FROM campaigns c
WHERE c.status!='DRAFT' OR EXISTS(SELECT 1 FROM fulfillment_orders o WHERE o.campaign_id=c.id);

ALTER TABLE fulfillment_orders
    ADD COLUMN stock_bucket TINYINT UNSIGNED NOT NULL DEFAULT 0,
    ADD CONSTRAINT fk_order_stock_bucket FOREIGN KEY (campaign_id,stock_bucket)
        REFERENCES campaign_stock_buckets(campaign_id,bucket_no);

ALTER TABLE campaigns
    ADD COLUMN stock_bucket_count TINYINT UNSIGNED NOT NULL DEFAULT 1,
    ADD CONSTRAINT ck_campaign_bucket_count CHECK (stock_bucket_count BETWEEN 1 AND 32),
    DROP CHECK ck_campaign_stock_sum,
    DROP CHECK ck_campaign_stock_nonnegative,
    DROP COLUMN available_stock, DROP COLUMN reserved_stock, DROP COLUMN issued_stock,
    ADD CONSTRAINT ck_campaign_total_stock CHECK (total_stock BETWEEN 1 AND 1000000000);

CREATE VIEW campaign_stock_totals AS
    SELECT campaign_id, SUM(available_stock) AS available_stock,
           SUM(reserved_stock) AS reserved_stock, SUM(issued_stock) AS issued_stock
    FROM campaign_stock_buckets GROUP BY campaign_id;
