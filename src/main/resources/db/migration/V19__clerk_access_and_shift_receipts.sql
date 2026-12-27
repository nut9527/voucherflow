-- 保留原门店与店员外键，停用后历史核销回执仍可交班、复核。
ALTER TABLE users
    ADD COLUMN clerk_disabled_at DATETIME(3) NULL,
    ADD CONSTRAINT ck_users_clerk_disabled CHECK (clerk_disabled_at IS NULL OR role='CLERK');

CREATE TABLE clerk_assignment_audit (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    clerk_id BIGINT NOT NULL,
    operator_id BIGINT NOT NULL,
    action VARCHAR(16) NOT NULL,
    from_store_id BIGINT NOT NULL,
    to_store_id BIGINT,
    reason VARCHAR(200) NOT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    CONSTRAINT fk_clerk_audit_clerk FOREIGN KEY (clerk_id) REFERENCES users(id),
    CONSTRAINT fk_clerk_audit_operator FOREIGN KEY (operator_id) REFERENCES users(id),
    CONSTRAINT fk_clerk_audit_from FOREIGN KEY (from_store_id) REFERENCES stores(id),
    CONSTRAINT fk_clerk_audit_to FOREIGN KEY (to_store_id) REFERENCES stores(id),
    CONSTRAINT ck_clerk_audit_change CHECK (
        (action='DISABLE' AND to_store_id IS NULL) OR
        (action='TRANSFER' AND to_store_id IS NOT NULL AND to_store_id<>from_store_id)),
    CONSTRAINT ck_clerk_audit_reason CHECK (CHAR_LENGTH(TRIM(reason)) > 0),
    INDEX ix_clerk_audit_page (clerk_id,id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE INDEX ix_receipt_shift ON redemption_records(store_id,created_at,id);
