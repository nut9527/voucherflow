-- 旧 Worker 会把首次排队超时的订单暂停。升级时只重新排队，登记尝试仍由新 Worker 持订单锁处理。
UPDATE fulfillment_orders o
SET o.job_state='READY', o.next_action='ISSUE', o.next_run_at=UTC_TIMESTAMP(3), o.revision=o.revision+1
WHERE o.job_state='PAUSED' AND o.fulfillment_mode='SUPPLIER' AND o.status IN ('PENDING','UNKNOWN')
  AND o.issue_attempts=0 AND o.last_result_version IS NULL
  AND o.idempotency_deadline_at>UTC_TIMESTAMP(3) AND o.expires_at>UTC_TIMESTAMP(3)
  AND NOT EXISTS (SELECT 1 FROM fulfillment_attempts a WHERE a.order_id=o.id AND a.action='ISSUE')
  AND NOT EXISTS (SELECT 1 FROM supplier_receipts r WHERE r.order_id=o.id
                  AND (r.status<>'NOT_FOUND' OR r.apply_state='CONFLICT'));
