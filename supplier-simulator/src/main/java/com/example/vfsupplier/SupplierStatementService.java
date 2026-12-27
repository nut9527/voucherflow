package com.example.vfsupplier;

import com.example.vfsupplier.SupplierDtos.Statement;
import com.example.vfsupplier.SupplierDtos.StatementLine;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

/** 以请求创建时间划定账期，首读时冻结当时可见的状态与凭证，后续只按行号翻页。 */
@Service
public class SupplierStatementService {
    private static final long MAX_PERIOD_MS = Duration.ofDays(31).toMillis();
    private final JdbcTemplate jdbc;

    public SupplierStatementService(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    private record Header(long fromMs, long untilMs, long totalRows, String checksum) {}

    @Transactional
    public Statement page(String batchId, long fromMs, long untilMs, long afterLine, int limit) {
        if (fromMs < 0
                || untilMs <= fromMs
                || untilMs > System.currentTimeMillis()
                || untilMs - fromMs > MAX_PERIOD_MS
                || afterLine < 0
                || limit < 1
                || limit > 100) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid statement range");
        }
        Header header = header(batchId, false);
        if (header == null) {
            // 并发首读在批次主键上串行。明细和校验值随头记录一起提交，失败可用原批次重试。
            jdbc.update(
                    """
                    INSERT INTO supplier_statements(batch_id,from_ms,until_ms) VALUES(?,?,?)
                    ON DUPLICATE KEY UPDATE batch_id=batch_id
                    """,
                    batchId,
                    fromMs,
                    untilMs);
            header = header(batchId, true);
            if (header.checksum() == null) header = freeze(batchId, fromMs, untilMs);
        }
        if (header.fromMs() != fromMs || header.untilMs() != untilMs) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Statement period differs");
        }
        if (afterLine > header.totalRows()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid statement cursor");
        }
        return new Statement(
                batchId,
                fromMs,
                untilMs,
                header.totalRows(),
                header.checksum(),
                lines(batchId, afterLine, limit));
    }

    private Header header(String batchId, boolean lock) {
        String sql =
                "SELECT from_ms,until_ms,total_rows,checksum FROM supplier_statements WHERE batch_id=?";
        return jdbc
                .query(
                        lock ? sql + " FOR UPDATE" : sql,
                        (rs, i) ->
                                new Header(
                                        rs.getLong(1),
                                        rs.getLong(2),
                                        rs.getLong(3),
                                        rs.getString(4)),
                        batchId)
                .stream()
                .findFirst()
                .orElse(null);
    }

    private Header freeze(String batchId, long fromMs, long untilMs) {
        // READ COMMITTED 下同一条 SELECT 同时观察请求和券，翻页不再连接实时表。
        long count =
                jdbc.update(
                        """
                        INSERT INTO supplier_statement_lines
                          (batch_id,line_no,request_no,product_code,subject_ref,status,result_version,voucher_ref)
                        SELECT ?, ROW_NUMBER() OVER (ORDER BY r.request_no), r.request_no, r.product_code,
                               r.subject_ref, r.status, r.result_version, v.voucher_ref
                        FROM supplier_requests r LEFT JOIN supplier_vouchers v ON v.request_no=r.request_no
                        WHERE r.created_at>=? AND r.created_at<?
                        """,
                        batchId,
                        LocalDateTime.ofInstant(Instant.ofEpochMilli(fromMs), ZoneOffset.UTC),
                        LocalDateTime.ofInstant(Instant.ofEpochMilli(untilMs), ZoneOffset.UTC));
        String checksum =
                Protocol.fingerprint(batchId, Long.toString(fromMs), Long.toString(untilMs));
        long after = 0;
        while (after < count) {
            var page = lines(batchId, after, 500);
            if (page.isEmpty()) throw new IllegalStateException("Missing statement rows");
            for (var row : page) {
                checksum =
                        Protocol.fingerprint(
                                checksum,
                                Long.toString(row.lineNo()),
                                row.requestNo(),
                                row.productCode(),
                                row.subjectRef(),
                                row.status(),
                                Long.toString(row.resultVersion()),
                                row.voucherRef());
                after = row.lineNo();
            }
        }
        jdbc.update(
                "UPDATE supplier_statements SET total_rows=?,checksum=? WHERE batch_id=?",
                count,
                checksum,
                batchId);
        return new Header(fromMs, untilMs, count, checksum);
    }

    private List<StatementLine> lines(String batchId, long afterLine, int limit) {
        return jdbc.query(
                """
                SELECT line_no,request_no,product_code,subject_ref,status,result_version,voucher_ref
                FROM supplier_statement_lines
                WHERE batch_id=? AND line_no>? ORDER BY line_no LIMIT ?
                """,
                (rs, i) ->
                        new StatementLine(
                                rs.getLong("line_no"),
                                rs.getString("request_no"),
                                rs.getString("product_code"),
                                rs.getString("subject_ref"),
                                rs.getString("status"),
                                rs.getLong("result_version"),
                                rs.getString("voucher_ref")),
                batchId,
                afterLine,
                limit);
    }
}
