-- 对账单以供应商和合同为边界。与按活动扫描的 reconciliation_runs 分开，允许远端孤单没有本地订单。
CREATE INDEX ix_order_statement ON fulfillment_orders(supplier_id,contract_version,created_at);

CREATE TABLE supplier_statements (
    batch_id CHAR(36) PRIMARY KEY,
    supplier_id VARCHAR(64) NOT NULL,
    contract_version VARCHAR(64) NOT NULL,
    from_ms BIGINT NOT NULL,
    until_ms BIGINT NOT NULL,
    created_by BIGINT NOT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    state VARCHAR(16) NOT NULL DEFAULT 'IMPORTING',
    local_count BIGINT NOT NULL DEFAULT 0,
    total_rows BIGINT,
    expected_hash CHAR(64),
    rolling_hash CHAR(64) NOT NULL,
    last_line BIGINT NOT NULL DEFAULT 0,
    check_after DATETIME(3),
    check_cursor BIGINT NOT NULL DEFAULT 0,
    checked_count BIGINT NOT NULL DEFAULT 0,
    difference_count BIGINT NOT NULL DEFAULT 0,
    finished_at DATETIME(3),
    FOREIGN KEY (created_by) REFERENCES users(id),
    CONSTRAINT ck_statement_state CHECK (state IN ('IMPORTING','WAITING','CHECKING','COMPLETED','INVALID')),
    INDEX ix_statement_period(supplier_id,from_ms,until_ms)
) ENGINE=InnoDB;

-- 唯一键是行号而非请求号，重复记录原样保留。
CREATE TABLE supplier_statement_rows (
    batch_id CHAR(36) NOT NULL,
    line_no BIGINT NOT NULL,
    request_no CHAR(36) NOT NULL,
    product_code VARCHAR(128) NOT NULL,
    subject_ref VARCHAR(128) NOT NULL,
    status VARCHAR(16) NOT NULL,
    result_version BIGINT NOT NULL,
    voucher_ref VARCHAR(128),
    PRIMARY KEY(batch_id,line_no),
    FOREIGN KEY (batch_id) REFERENCES supplier_statements(batch_id),
    INDEX ix_statement_request(batch_id,request_no,line_no)
) ENGINE=InnoDB;

-- 创建时冻结本地值，每次导入将对端号并入集合。首个行号用于定位原文，不能覆盖重复行。
CREATE TABLE supplier_statement_matches (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    batch_id CHAR(36) NOT NULL,
    request_no CHAR(36) NOT NULL,
    order_id BIGINT,
    revision BIGINT,
    product_code VARCHAR(128),
    subject_ref VARCHAR(128),
    status VARCHAR(16),
    last_version BIGINT,
    voucher_ref VARCHAR(128),
    late BOOLEAN,
    first_line BIGINT,
    copies BIGINT NOT NULL DEFAULT 0,
    FOREIGN KEY (batch_id) REFERENCES supplier_statements(batch_id),
    UNIQUE KEY uk_statement_match(batch_id,request_no),
    INDEX ix_statement_cursor(batch_id,id)
) ENGINE=InnoDB;

CREATE TABLE supplier_statement_diffs (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    batch_id CHAR(36) NOT NULL,
    request_no CHAR(36) NOT NULL,
    order_id BIGINT,
    diff_type VARCHAR(48) NOT NULL,
    evidence JSON NOT NULL,
    repair_diff_id BIGINT,
    checked_by BIGINT NOT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    FOREIGN KEY (batch_id,request_no) REFERENCES supplier_statement_matches(batch_id,request_no),
    FOREIGN KEY (repair_diff_id) REFERENCES reconciliation_diffs(id),
    FOREIGN KEY (checked_by) REFERENCES users(id),
    UNIQUE KEY uk_statement_dispatch(batch_id,request_no),
    INDEX ix_statement_diffs(batch_id,id)
) ENGINE=InnoDB;
