-- Run after all previous-version writers, dispatchers and consumers have stopped.
UPDATE fulfillment_orders o
SET job_state = CASE WHEN status IN ('PENDING','UNKNOWN') THEN 'READY' ELSE 'DONE' END,
    next_action = CASE WHEN status IN ('PENDING','UNKNOWN') AND (
        issue_attempts > 0 OR query_attempts > 0 OR last_result_version IS NOT NULL
        OR EXISTS (SELECT 1 FROM fulfillment_attempts a WHERE a.order_id=o.id)
        OR EXISTS (SELECT 1 FROM supplier_receipts r WHERE r.order_id=o.id)
    ) THEN 'QUERY' ELSE next_action END,
    next_run_at = UTC_TIMESTAMP(3), revision = revision + 1
WHERE job_state = 'WAITING_EVENT';

-- A terminal order has one in-app notification, including orders still awaiting delivery.
INSERT INTO notifications (event_id,user_id,order_id,voucher_id,channel,content,created_at)
SELECT UUID(),o.user_id,o.id,v.id,'IN_APP',
       CASE o.status WHEN 'FULFILLED' THEN '权益已发放，可在券包中查看。'
                     ELSE '权益发放未完成，预留名额已释放。' END,
       COALESCE(o.completed_at,v.issued_at,o.created_at)
FROM fulfillment_orders o
LEFT JOIN user_vouchers v ON v.order_id=o.id
LEFT JOIN notifications n ON n.order_id=o.id AND n.channel='IN_APP'
WHERE o.status IN ('FULFILLED','FAILED') AND n.id IS NULL;

-- Stop before retiring any event data if the business records disagree.
CREATE TEMPORARY TABLE v12_cutover_checks (
    stock_matches_ledger BOOLEAN NOT NULL,
    terminal_notice_matches_order BOOLEAN NOT NULL,
    CONSTRAINT ck_v12_stock_ledger CHECK (stock_matches_ledger = TRUE),
    CONSTRAINT ck_v12_terminal_notice CHECK (terminal_notice_matches_order = TRUE)
);
INSERT INTO v12_cutover_checks SELECT
    NOT EXISTS (
        SELECT 1 FROM campaigns c
        LEFT JOIN (
            SELECT campaign_id,SUM(delta_available) da,SUM(delta_reserved) dr,SUM(delta_issued) di
            FROM stock_ledger GROUP BY campaign_id
        ) l ON l.campaign_id=c.id
        WHERE c.available_stock <> c.total_stock + COALESCE(l.da,0)
           OR c.reserved_stock <> COALESCE(l.dr,0) OR c.issued_stock <> COALESCE(l.di,0)
    ),
    NOT EXISTS (
        SELECT 1 FROM fulfillment_orders o
        LEFT JOIN user_vouchers v ON v.order_id=o.id
        LEFT JOIN notifications n ON n.order_id=o.id AND n.channel='IN_APP'
        WHERE o.status IN ('FULFILLED','FAILED')
          AND (n.id IS NULL OR n.user_id<>o.user_id OR NOT (n.voucher_id <=> v.id)
               OR (o.status='FULFILLED') <> (v.id IS NOT NULL))
    );
DROP TEMPORARY TABLE v12_cutover_checks;

ALTER TABLE fulfillment_orders
    DROP CHECK ck_job_state,
    ADD CONSTRAINT ck_job_state_active CHECK (job_state IN ('READY','RUNNING','PAUSED','DONE'));

ALTER TABLE notifications
    ADD CONSTRAINT uk_notification_order_channel UNIQUE (order_id,channel),
    DROP INDEX uk_notification_event_user_channel,
    DROP COLUMN event_id;

UPDATE reconciliation_diffs SET state='RESOLVED', resolved_at=UTC_TIMESTAMP(3)
WHERE target_event_id IS NOT NULL AND state<>'RESOLVED';

DROP TABLE consumed_events, outbox_events;
