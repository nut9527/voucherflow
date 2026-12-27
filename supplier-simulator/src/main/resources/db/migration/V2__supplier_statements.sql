CREATE INDEX ix_supplier_statement_period ON supplier_requests(created_at, request_no);

CREATE TABLE supplier_statements (
 batch_id CHAR(36) PRIMARY KEY,
 from_ms BIGINT NOT NULL,
 until_ms BIGINT NOT NULL,
 total_rows BIGINT NOT NULL DEFAULT 0,
 checksum CHAR(64),
 created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
 CONSTRAINT ck_statement_period CHECK (from_ms >= 0 AND until_ms > from_ms)
) ENGINE=InnoDB;

CREATE TABLE supplier_statement_lines (
 batch_id CHAR(36) NOT NULL,
 line_no BIGINT NOT NULL,
 request_no CHAR(36) NOT NULL,
 product_code VARCHAR(128) NOT NULL,
 subject_ref VARCHAR(128) NOT NULL,
 status VARCHAR(16) NOT NULL,
 result_version BIGINT NOT NULL,
 voucher_ref CHAR(36),
 PRIMARY KEY(batch_id, line_no),
 FOREIGN KEY(batch_id) REFERENCES supplier_statements(batch_id)
) ENGINE=InnoDB;
