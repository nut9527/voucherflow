package com.example.voucherflow.issuance;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.common.PageQuery;
import com.example.voucherflow.common.PageResult;
import com.example.voucherflow.identity.CurrentUser;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

/** 供运营根据本地已提交的记录追踪履约进度，查看待处理的对账差异。 */
@Service
public class FulfillmentOperationsQuery {
    public record Summary(
            String orderId,
            String campaignId,
            String status,
            String jobState,
            long waitSeconds,
            String lastStep,
            String nextAction,
            String diffId,
            String diffType,
            String diffRunId) {}

    public record Entry(Instant at, String step, String reference, String detail) {}

    public record Timeline(Summary order, List<Entry> entries, boolean truncated) {}

    public record ClaimTrace(
            String claimId,
            String campaignId,
            String orderId,
            String status,
            String reason,
            String voucherId,
            Redemption redemption) {}

    public record Redemption(String id, String storeId, String operatorId, Instant createdAt) {}

    private static final String SUMMARY =
            """
            SELECT o.id,o.campaign_id,o.status,o.job_state,
                   TIMESTAMPDIFF(SECOND,o.created_at,COALESCE(o.completed_at,UTC_TIMESTAMP(3))) AS wait_seconds,
                   CASE WHEN v.id IS NOT NULL THEN 'VOUCHER_ISSUED'
                        WHEN o.status='FAILED' THEN 'RESERVATION_RELEASED'
                        WHEN EXISTS(SELECT 1 FROM supplier_receipts r WHERE r.order_id=o.id) THEN 'SUPPLIER_RECEIPT_RECORDED'
                        WHEN o.attempt_count>0 THEN 'ATTEMPT_REGISTERED'
                        WHEN o.job_state='READY' THEN 'TASK_REGISTERED'
                        ELSE 'ORDER_ACCEPTED' END AS last_step,
                   d.id AS diff_id,d.diff_type,d.run_id AS diff_run_id,
                   CASE WHEN d.state='REVIEW_ONLY' THEN 'REVIEW_MANUALLY'
                        WHEN d.id IS NOT NULL THEN 'PREVIEW_REPAIR'
                        WHEN o.status IN ('FULFILLED','FAILED') THEN 'NONE'
                        ELSE 'START_RECONCILIATION' END AS next_action
            FROM fulfillment_orders o
            LEFT JOIN user_vouchers v ON v.order_id=o.id
            LEFT JOIN LATERAL (
                SELECT id,diff_type,run_id,state FROM reconciliation_diffs
                WHERE order_id=o.id AND state IN ('OPEN','REVIEW_ONLY','NEEDS_RECHECK')
                ORDER BY FIELD(state,'OPEN','REVIEW_ONLY','NEEDS_RECHECK'),id DESC LIMIT 1
            ) d ON TRUE
            """;
    private static final int HISTORY_LIMIT = 200;
    private static final String HISTORY =
            """
            SELECT * FROM (
              SELECT created_at AS at_time,10 AS seq,'ORDER_ACCEPTED' AS step,CAST(id AS CHAR) AS ref,fulfillment_mode AS detail
                FROM fulfillment_orders WHERE id=:id
              UNION ALL SELECT started_at,50,'ATTEMPT_REGISTERED',id,action FROM fulfillment_attempts WHERE order_id=:id
              UNION ALL SELECT finished_at,60,'ATTEMPT_FINISHED',id,outcome FROM fulfillment_attempts
                WHERE order_id=:id AND finished_at IS NOT NULL
              UNION ALL SELECT observed_at,70,'SUPPLIER_RECEIPT_RECORDED',CAST(id AS CHAR),CONCAT(source,'/',status)
                FROM supplier_receipts WHERE order_id=:id
              UNION ALL SELECT issued_at,80,'VOUCHER_ISSUED',CAST(id AS CHAR),'FULFILLED' FROM user_vouchers WHERE order_id=:id
              UNION ALL SELECT completed_at,80,'RESERVATION_RELEASED',CAST(id AS CHAR),'FAILED'
                FROM fulfillment_orders WHERE id=:id AND status='FAILED'
              UNION ALL SELECT created_at,90,'REPAIR_RECORDED',command_id,operation FROM repair_commands WHERE order_id=:id
            ) history ORDER BY at_time DESC,seq DESC,ref DESC LIMIT :count
            """;

    private final JdbcClient jdbc;
    private final CurrentUser user;

    public FulfillmentOperationsQuery(JdbcClient jdbc, CurrentUser user) {
        this.jdbc = jdbc;
        this.user = user;
    }

    public ClaimTrace claim(UUID id) {
        user.requireAdminId();
        return jdbc.sql(
                        """
                SELECT c.campaign_id,c.order_id,COALESCE(o.status,'REJECTED') AS status,
                       COALESCE(c.rejection,IF(o.status='FAILED',s.status,NULL)) AS reason,
                       v.id AS voucher_id,r.id AS receipt_id,r.store_id,r.operator_id,r.created_at
                FROM claim_results c
                LEFT JOIN fulfillment_orders o ON o.id=c.order_id
                LEFT JOIN supplier_receipts s ON s.id=o.last_accepted_receipt_id
                LEFT JOIN user_vouchers v ON v.order_id=o.id
                LEFT JOIN redemption_records r ON r.voucher_id=v.id
                WHERE c.claim_id=:id
                UNION ALL
                SELECT i.campaign_id,NULL,'QUEUED',NULL,NULL,NULL,NULL,NULL,NULL
                FROM claim_inbox i
                WHERE i.claim_id=:id AND i.status='PENDING'
                  AND NOT EXISTS(SELECT 1 FROM claim_results decision WHERE decision.claim_id=i.claim_id)
                """)
                .param("id", id.toString())
                .query(
                        (r, n) -> {
                            String receiptId = r.getString("receipt_id");
                            Redemption receipt =
                                    receiptId == null
                                            ? null
                                            : new Redemption(
                                                    receiptId,
                                                    r.getString("store_id"),
                                                    r.getString("operator_id"),
                                                    r.getObject("created_at", LocalDateTime.class)
                                                            .toInstant(ZoneOffset.UTC));
                            return new ClaimTrace(
                                    id.toString(),
                                    r.getString("campaign_id"),
                                    r.getString("order_id"),
                                    r.getString("status"),
                                    r.getString("reason"),
                                    r.getString("voucher_id"),
                                    receipt);
                        })
                .optional()
                .orElseThrow(() -> new BusinessException(ErrorCode.NOT_FOUND));
    }

    public PageResult<Summary> overdue(Long campaignId, long ageSeconds, PageQuery page) {
        user.requireAdminId();
        if (ageSeconds < 0 || (campaignId != null && campaignId <= 0)) {
            throw new BusinessException(ErrorCode.VALIDATION_ERROR);
        }
        String sql =
                SUMMARY
                        + """
                WHERE o.fulfillment_mode='SUPPLIER' AND o.status IN ('PENDING','UNKNOWN')
                  AND o.id>:after AND o.created_at<=TIMESTAMPADD(SECOND,-:age,UTC_TIMESTAMP(3))
                """
                        + (campaignId == null ? "" : " AND o.campaign_id=:campaign")
                        + " ORDER BY o.id LIMIT :count";
        var query =
                jdbc.sql(sql)
                        .param("after", page.afterId())
                        .param("age", ageSeconds)
                        .param("count", page.size() + 1);
        if (campaignId != null) query = query.param("campaign", campaignId);
        return PageResult.of(
                query.query(FulfillmentOperationsQuery::summary).list(),
                page.size(),
                Summary::orderId);
    }

    /** 摘要与时间线共用数据库快照，避免并发回调让两部分读到不同阶段。 */
    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    public Timeline timeline(long id) {
        user.requireAdminId();
        var order =
                jdbc.sql(SUMMARY + " WHERE o.id=:id")
                        .param("id", id)
                        .query(FulfillmentOperationsQuery::summary)
                        .optional()
                        .orElseThrow(() -> new BusinessException(ErrorCode.NOT_FOUND));
        var history =
                jdbc.sql(HISTORY)
                        .param("id", id)
                        .param("count", HISTORY_LIMIT + 1)
                        .query(
                                (r, n) ->
                                        new Entry(
                                                r.getObject("at_time", LocalDateTime.class)
                                                        .toInstant(ZoneOffset.UTC),
                                                r.getString("step"),
                                                r.getString("ref"),
                                                r.getString("detail")))
                        .list();
        // 倒序多取一条以判断是否截断，再将保留的最近记录按时间正序返回。
        int size = Math.min(history.size(), HISTORY_LIMIT);
        return new Timeline(
                order, List.copyOf(history.subList(0, size).reversed()), history.size() > size);
    }

    private static Summary summary(ResultSet r, int row) throws SQLException {
        return new Summary(
                r.getString("id"),
                r.getString("campaign_id"),
                r.getString("status"),
                r.getString("job_state"),
                r.getLong("wait_seconds"),
                r.getString("last_step"),
                r.getString("next_action"),
                r.getString("diff_id"),
                r.getString("diff_type"),
                r.getString("diff_run_id"));
    }
}
