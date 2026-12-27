-- 新任务与让出一批后的任务使用同一 UTC 微秒队列。保留历史 started_at 和冻结的截止范围。
ALTER TABLE reconciliation_runs ADD COLUMN queued_at DATETIME(6) NULL;

-- 旧版写入明确传入 cutoff_at。计算列求值时 started_at 的默认时间可能还未填入。
-- 过期任务按到期顺序接管，已完成行不再参与调度。
ALTER TABLE reconciliation_runs ADD COLUMN claimable_at DATETIME(6) GENERATED ALWAYS AS (
    CASE WHEN state='READY' THEN COALESCE(queued_at,cutoff_at)
         WHEN state='RUNNING' THEN lease_until END
) VIRTUAL;

CREATE INDEX ix_reconciliation_claimable ON reconciliation_runs(claimable_at,id);
