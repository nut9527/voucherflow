CREATE TABLE stores (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    name VARCHAR(128) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

ALTER TABLE users
    DROP CHECK ck_users_role,
    ADD COLUMN store_id BIGINT,
    ADD CONSTRAINT fk_user_store FOREIGN KEY (store_id) REFERENCES stores(id),
    ADD CONSTRAINT ck_users_role CHECK (
        (role IN ('USER','ADMIN') AND store_id IS NULL) OR (role='CLERK' AND store_id IS NOT NULL));

ALTER TABLE campaigns
    ADD COLUMN store_id BIGINT,
    ADD COLUMN redeemable_item VARCHAR(128),
    ADD COLUMN usage_rules VARCHAR(1000),
    ADD INDEX ix_campaign_store_page (store_id,id),
    ADD CONSTRAINT fk_campaign_store FOREIGN KEY (store_id) REFERENCES stores(id),
    ADD CONSTRAINT ck_campaign_store_terms CHECK (
        (store_id IS NULL AND redeemable_item IS NULL AND usage_rules IS NULL)
        OR (store_id IS NOT NULL AND redeemable_item IS NOT NULL AND usage_rules IS NOT NULL));

-- 老券保持通用。新门店券签发时从活动复制门店，并生成独立随机码。
ALTER TABLE user_vouchers
    ADD COLUMN store_id BIGINT,
    ADD COLUMN redemption_code CHAR(32) CHARACTER SET ascii COLLATE ascii_bin,
    ADD UNIQUE KEY uk_voucher_redemption_code (redemption_code),
    ADD CONSTRAINT fk_voucher_store FOREIGN KEY (store_id) REFERENCES stores(id),
    ADD CONSTRAINT ck_voucher_store_code CHECK (
        (store_id IS NULL AND redemption_code IS NULL) OR (store_id IS NOT NULL AND redemption_code IS NOT NULL));

ALTER TABLE redemption_records
    ADD COLUMN store_id BIGINT,
    ADD CONSTRAINT fk_redemption_store FOREIGN KEY (store_id) REFERENCES stores(id);
