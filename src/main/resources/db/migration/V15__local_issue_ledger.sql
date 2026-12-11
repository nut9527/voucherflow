ALTER TABLE campaigns
    ADD COLUMN local_ledger_version TINYINT NOT NULL DEFAULT 1,
    ADD CONSTRAINT ck_local_ledger_version CHECK (local_ledger_version IN (1,2));

ALTER TABLE stock_ledger
    ADD COLUMN stock_bucket TINYINT UNSIGNED NULL,
    MODIFY COLUMN terminal_order_id BIGINT GENERATED ALWAYS AS (
        CASE WHEN entry_type IN ('CONFIRM','RELEASE','LOCAL_ISSUE') THEN order_id ELSE NULL END
    ) STORED,
    DROP CHECK ck_ledger_delta,
    ADD CONSTRAINT ck_ledger_delta CHECK (
        (entry_type='RESERVE' AND delta_available=-1 AND delta_reserved=1 AND delta_issued=0)
        OR (entry_type='CONFIRM' AND delta_available=0 AND delta_reserved=-1 AND delta_issued=1)
        OR (entry_type='RELEASE' AND delta_available=1 AND delta_reserved=-1 AND delta_issued=0)
        OR (entry_type='LOCAL_ISSUE' AND stock_bucket IS NOT NULL AND delta_available=-1 AND delta_reserved=0 AND delta_issued=1)
    );
