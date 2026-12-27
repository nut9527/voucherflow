package com.example.voucherflow.reconciliation;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.fulfillment.supplier.SupplierProtocol.Result;
import com.example.voucherflow.fulfillment.supplier.SupplierStatementPage;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class SupplierStatementStore {
    public record Batch(
            String batchId,
            String supplierId,
            String contractVersion,
            long fromMs,
            long untilMs,
            String state,
            long localCount,
            Long totalRows,
            long lastLine,
            String checksum,
            String rollingHash,
            Instant checkAfter,
            long checkCursor,
            long checked,
            long differenceCount) {}

    public record Finding(
            String id,
            String requestNo,
            String orderId,
            String diffType,
            String state,
            String repairDiffId,
            String evidence) {}

    record Local(
            long orderId,
            long revision,
            String productCode,
            String subjectRef,
            String status,
            Long lastVersion,
            String voucherRef,
            boolean late) {}

    record Match(
            long id, String requestNo, Local frozen, long firstLine, long copies, Result remote) {}

    private final JdbcTemplate jdbc;

    public SupplierStatementStore(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    Batch batch(String id, boolean lock) {
        return jdbc
                .query(
                        "SELECT * FROM supplier_statements WHERE batch_id=?"
                                + (lock ? " FOR UPDATE" : ""),
                        (r, n) -> {
                            var due = r.getObject("check_after", LocalDateTime.class);
                            return new Batch(
                                    id,
                                    r.getString("supplier_id"),
                                    r.getString("contract_version"),
                                    r.getLong("from_ms"),
                                    r.getLong("until_ms"),
                                    r.getString("state"),
                                    r.getLong("local_count"),
                                    r.getObject("total_rows", Long.class),
                                    r.getLong("last_line"),
                                    r.getString("expected_hash"),
                                    r.getString("rolling_hash"),
                                    due == null ? null : due.toInstant(ZoneOffset.UTC),
                                    r.getLong("check_cursor"),
                                    r.getLong("checked_count"),
                                    r.getLong("difference_count"));
                        },
                        id)
                .stream()
                .findFirst()
                .orElseThrow(() -> new BusinessException(ErrorCode.NOT_FOUND));
    }

    // 先锁定批次身份，再以一条 SQL 固定本地观察值。重放创建请求不重新采样。
    Batch create(
            String id, String supplier, String contract, long from, long until, long operator) {
        try {
            jdbc.update(
                    """
                INSERT INTO supplier_statements(batch_id,supplier_id,contract_version,from_ms,until_ms,created_by,rolling_hash)
                VALUES (?,?,?,?,?,?,?)
                """,
                    id,
                    supplier,
                    contract,
                    from,
                    until,
                    operator,
                    SupplierStatementPage.seed(id, from, until));
        } catch (DuplicateKeyException duplicate) {
            var prior = batch(id, true);
            if (prior.fromMs() != from
                    || prior.untilMs() != until
                    || !prior.supplierId().equals(supplier)
                    || !prior.contractVersion().equals(contract))
                throw new BusinessException(ErrorCode.COMMAND_CONFLICT);
            return prior;
        }
        int count =
                jdbc.update(
                        """
            INSERT INTO supplier_statement_matches(batch_id,request_no,order_id,revision,product_code,
                subject_ref,status,last_version,voucher_ref,late)
            SELECT ?,o.request_no,o.id,o.revision,o.product_code,o.subject_ref,o.status,o.last_result_version,
                v.supplier_voucher_ref,o.late_fulfillment OR COALESCE(o.completed_at>=o.expires_at,0)
            FROM fulfillment_orders o LEFT JOIN user_vouchers v ON v.order_id=o.id
            WHERE o.fulfillment_mode='SUPPLIER' AND o.supplier_id=? AND o.contract_version=?
              AND o.created_at>=? AND o.created_at<?
            """,
                        id,
                        supplier,
                        contract,
                        utc(from),
                        utc(until));
        jdbc.update("UPDATE supplier_statements SET local_count=? WHERE batch_id=?", count, id);
        return batch(id, false);
    }

    private static LocalDateTime utc(long ms) {
        return LocalDateTime.ofInstant(Instant.ofEpochMilli(ms), ZoneOffset.UTC);
    }

    // 外呼结束后才锁批次，游标不变才可以提交。明细、校验进度、对比集合同时落库。
    Batch append(Batch requested, SupplierStatementPage page, long graceMs) {
        var current = batch(requested.batchId(), true);
        if (!current.equals(requested)) return current;
        String id = current.batchId();
        if (current.totalRows() != null
                && (current.totalRows() != page.totalRows()
                        || !current.checksum().equals(page.checksum()))) {
            jdbc.update("UPDATE supplier_statements SET state='INVALID' WHERE batch_id=?", id);
            return batch(id, false);
        }
        long cursor = current.lastLine();
        String hash = current.rollingHash();
        for (var row : page.rows()) {
            cursor = row.lineNo();
            hash = row.extend(hash);
        }
        if (!page.rows().isEmpty()) {
            jdbc.batchUpdate(
                    """
                INSERT INTO supplier_statement_rows(batch_id,line_no,request_no,product_code,subject_ref,status,result_version,voucher_ref)
                VALUES (?,?,?,?,?,?,?,?)
                """,
                    page.rows().stream()
                            .map(
                                    row ->
                                            new Object[] {
                                                id,
                                                row.lineNo(),
                                                row.requestNo(),
                                                row.productCode(),
                                                row.subjectRef(),
                                                row.status(),
                                                row.resultVersion(),
                                                row.voucherRef()
                                            })
                            .toList());
            jdbc.batchUpdate(
                    """
                INSERT INTO supplier_statement_matches(batch_id,request_no,first_line,copies) VALUES (?,?,?,1) AS incoming
                ON DUPLICATE KEY UPDATE first_line=COALESCE(supplier_statement_matches.first_line,incoming.first_line),
                    copies=supplier_statement_matches.copies+1
                """,
                    page.rows().stream()
                            .map(row -> new Object[] {id, row.requestNo(), row.lineNo()})
                            .toList());
        }
        String state = "IMPORTING";
        if (cursor == page.totalRows())
            state = hash.equals(page.checksum()) ? "WAITING" : "INVALID";
        jdbc.update(
                """
            UPDATE supplier_statements SET total_rows=?,expected_hash=?,rolling_hash=?,last_line=?,state=?,
                check_after=IF(?='WAITING',TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(3)),NULL)
            WHERE batch_id=?
            """,
                page.totalRows(),
                page.checksum(),
                hash,
                cursor,
                state,
                state,
                graceMs * 1000,
                id);
        return batch(id, false);
    }

    private static Local local(ResultSet r) throws SQLException {
        if (r.getObject("order_id") == null) return null;
        return new Local(
                r.getLong("order_id"),
                r.getLong("revision"),
                r.getString("product_code"),
                r.getString("subject_ref"),
                r.getString("status"),
                r.getObject("last_version", Long.class),
                r.getString("voucher_ref"),
                r.getBoolean("late"));
    }

    List<Match> page(Batch b, int size) {
        return jdbc.query(
                """
            SELECT m.*,r.request_no AS remote_no,r.product_code AS product,r.subject_ref AS subject,
                r.status AS remote_status,r.result_version,r.voucher_ref AS voucher
            FROM supplier_statement_matches m LEFT JOIN supplier_statement_rows r
                ON r.batch_id=m.batch_id AND r.line_no=m.first_line
            WHERE m.batch_id=? AND m.id>? ORDER BY m.id LIMIT ?
            """,
                (r, n) ->
                        new Match(
                                r.getLong("id"),
                                r.getString("request_no"),
                                local(r),
                                r.getLong("first_line"),
                                r.getLong("copies"),
                                r.getString("remote_no") == null
                                        ? null
                                        : new Result(
                                                r.getString("remote_no"),
                                                r.getString("product"),
                                                r.getString("subject"),
                                                r.getString("remote_status"),
                                                r.getLong("result_version"),
                                                r.getString("voucher"))),
                b.batchId(),
                b.checkCursor(),
                size);
    }

    // 查单期间回调可能在本地提交。按原号做当前读，也检查跨账期的本地订单。
    Local lockCurrent(Batch b, String request) {
        return jdbc
                .query(
                        """
            SELECT o.id AS order_id,o.revision,o.product_code,o.subject_ref,o.status,o.last_result_version AS last_version,
                v.supplier_voucher_ref AS voucher_ref,o.late_fulfillment OR COALESCE(o.completed_at>=o.expires_at,0) AS late
            FROM fulfillment_orders o LEFT JOIN user_vouchers v ON v.order_id=o.id
            WHERE o.request_no=? AND o.fulfillment_mode='SUPPLIER' AND o.supplier_id=? AND o.contract_version=?
            FOR UPDATE
            """,
                        (r, n) -> local(r),
                        request,
                        b.supplierId(),
                        b.contractVersion())
                .stream()
                .findFirst()
                .orElse(null);
    }

    // 以已完成的单笔观察接入原有修复链路。远端孤单、重复行及冲突证据不创建可操作差异。
    Long openRepair(Local order, String type, long version, String evidence) {
        jdbc.update(
                """
            INSERT INTO reconciliation_runs(campaign_id,cutoff_at,state,last_seen_id,upper_order_id,scanned_count,finished_at)
            SELECT campaign_id,UTC_TIMESTAMP(3),'COMPLETED',id,id,1,UTC_TIMESTAMP(3) FROM fulfillment_orders WHERE id=?
            """,
                order.orderId());
        long run = jdbc.queryForObject("SELECT LAST_INSERT_ID()", Long.class);
        jdbc.update(
                """
            INSERT INTO reconciliation_diffs(run_id,order_id,diff_type,observed_revision,supplier_version,evidence,state)
            VALUES (?,?,?,?,?,?,'OPEN')
            """,
                run,
                order.orderId(),
                type,
                order.revision(),
                version,
                evidence);
        return jdbc.queryForObject("SELECT LAST_INSERT_ID()", Long.class);
    }

    void record(
            Batch b,
            Match m,
            Local order,
            String type,
            String evidence,
            Long repair,
            long operator) {
        jdbc.update(
                """
            INSERT INTO supplier_statement_diffs(batch_id,request_no,order_id,diff_type,evidence,repair_diff_id,checked_by)
            VALUES (?,?,?,?,?,?,?)
            """,
                b.batchId(),
                m.requestNo(),
                order == null ? null : order.orderId(),
                type,
                evidence,
                repair,
                operator);
    }

    void advance(Batch b, long cursor, long checked, int found, boolean last) {
        jdbc.update(
                """
            UPDATE supplier_statements SET check_cursor=?,checked_count=checked_count+?,
                difference_count=difference_count+?,state=?,finished_at=IF(?,UTC_TIMESTAMP(3),NULL)
            WHERE batch_id=?
            """,
                cursor,
                checked,
                found,
                last ? "COMPLETED" : "CHECKING",
                last,
                b.batchId());
    }

    List<Finding> diffs(String id, long cursor, int size) {
        return jdbc.query(
                """
            SELECT s.*,COALESCE(d.state,'REVIEW_ONLY') AS state
            FROM supplier_statement_diffs s LEFT JOIN reconciliation_diffs d ON d.id=s.repair_diff_id
            WHERE s.batch_id=? AND s.id>? ORDER BY s.id LIMIT ?
            """,
                (r, n) ->
                        new Finding(
                                r.getString("id"),
                                r.getString("request_no"),
                                r.getString("order_id"),
                                r.getString("diff_type"),
                                r.getString("state"),
                                r.getString("repair_diff_id"),
                                r.getString("evidence")),
                id,
                cursor,
                size);
    }
}
