package com.example.voucherflow.reconciliation;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.fulfillment.FulfillmentFinalizer.SupplierTerminal;
import com.example.voucherflow.fulfillment.FulfillmentProperties;
import com.example.voucherflow.fulfillment.ReceiptEvidence;
import com.example.voucherflow.fulfillment.supplier.SupplierProtocol;
import com.example.voucherflow.reconciliation.DifferenceClassifier.Observation;
import com.example.voucherflow.reconciliation.ReconciliationDtos.DiffDetail;
import com.example.voucherflow.reconciliation.ReconciliationDtos.RepairReceipt;
import com.example.voucherflow.reconciliation.ReconciliationDtos.RepairRequest;
import com.example.voucherflow.reconciliation.ReconciliationDtos.RunDetail;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

/** 持久化对账扫描边界、租约、差异及修复命令回执。 */
@Repository
public class ReconciliationStore {
    public record Accounting(boolean valid, Instant observedAt) {}

    public record Lease(
            long id,
            long campaignId,
            long cursor,
            long upperOrderId,
            String token,
            Accounting accounting) {}

    public record Command(String fingerprint, RepairReceipt receipt) {}

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final ObjectMapper json;
    private final ReconciliationProperties properties;
    private final FulfillmentProperties fulfillment;

    public ReconciliationStore(
            JdbcTemplate jdbc,
            TransactionTemplate tx,
            ObjectMapper json,
            ReconciliationProperties properties,
            FulfillmentProperties fulfillment) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.json = json;
        this.properties = properties;
        this.fulfillment = fulfillment;
    }

    public Instant now() {
        return jdbc.queryForObject(
                "SELECT UTC_TIMESTAMP(3)",
                (r, n) -> r.getObject(1, LocalDateTime.class).toInstant(ZoneOffset.UTC));
    }

    /** 创建任务时冻结订单编号上界，使扫描不会被持续新增的订单无限延长。 */
    public long create(long campaignId) {
        return tx.execute(
                s -> {
                    // 领取也先锁活动行，此处在同一锁内确定上界；冻结的是扫描集合，订单状态之后仍可变化。
                    if (jdbc.queryForList(
                                    "SELECT id FROM campaigns WHERE id=? FOR UPDATE",
                                    Long.class,
                                    campaignId)
                            .isEmpty()) throw new BusinessException(ErrorCode.NOT_FOUND);
                    long upper =
                            jdbc.queryForObject(
                                    "SELECT COALESCE(MAX(id),0) FROM fulfillment_orders WHERE campaign_id=?",
                                    Long.class,
                                    campaignId);
                    jdbc.update(
                            """
                            INSERT INTO reconciliation_runs(campaign_id,cutoff_at,upper_order_id,queued_at)
                            VALUES (?,UTC_TIMESTAMP(3),?,UTC_TIMESTAMP(6))
                            """,
                            campaignId,
                            upper);
                    return jdbc.queryForObject("SELECT LAST_INSERT_ID()", Long.class);
                });
    }

    public RunDetail run(long id) {
        return jdbc
                .query(
                        "SELECT * FROM reconciliation_runs WHERE id=?",
                        (r, n) ->
                                new RunDetail(
                                        r.getString("id"),
                                        r.getString("campaign_id"),
                                        r.getString("state"),
                                        r.getString("last_seen_id"),
                                        r.getString("upper_order_id"),
                                        r.getLong("scanned_count"),
                                        instant(r, "cutoff_at"),
                                        instant(r, "started_at"),
                                        instant(r, "finished_at")),
                        id)
                .stream()
                .findFirst()
                .orElseThrow(() -> new BusinessException(ErrorCode.NOT_FOUND));
    }

    // 先按可领取时间走索引，再筛选扫描者可处理的活动。相同时按任务号稳定排序。
    static final String CLAIM_SQL =
            """
            SELECT r.* FROM reconciliation_runs r FORCE INDEX (ix_reconciliation_claimable)
            STRAIGHT_JOIN campaigns c ON c.id=r.campaign_id
            WHERE r.claimable_at<=UTC_TIMESTAMP(6) AND (c.fulfillment_mode='LOCAL' OR ?)
            ORDER BY r.claimable_at,r.id LIMIT 1 FOR UPDATE OF r SKIP LOCKED
            """;

    /** 领取新批次或接管过期任务，保留上次提交的扫描游标和账目检查结果。 */
    public Optional<Lease> claim() {
        return tx.execute(
                s -> {
                    var rows =
                            jdbc.query(
                                    CLAIM_SQL,
                                    (r, n) ->
                                            new Lease(
                                                    r.getLong("id"),
                                                    r.getLong("campaign_id"),
                                                    r.getLong("last_seen_id"),
                                                    r.getLong("upper_order_id"),
                                                    UUID.randomUUID().toString(),
                                                    accounting(r)),
                                    fulfillment.isEnabled());
                    if (rows.isEmpty()) return Optional.empty();
                    var lease = rows.getFirst();
                    jdbc.update(
                            """
                                                                        UPDATE reconciliation_runs SET state='RUNNING',lease_token=?,
                                                                        lease_until=TIMESTAMPADD(SECOND,120,UTC_TIMESTAMP(3)) WHERE id=?
                                                                        """,
                            lease.token(),
                            lease.id());
                    return Optional.of(lease);
                });
    }

    /** 以订单编号作游标，在创建任务时冻结的上界内顺序扫描。 */
    public List<Observation> page(Lease lease) {
        // 扫描区间为 (cursor, upperOrderId]；cutoff_at 记录任务时间，实际分页边界以编号为准。
        return jdbc.query(
                """
                                                SELECT * FROM fulfillment_orders WHERE campaign_id=? AND id>? AND id<=?
                                                ORDER BY id LIMIT ?
                                                """,
                this::observation,
                lease.campaignId(),
                lease.cursor(),
                lease.upperOrderId(),
                properties.getBatchSize());
    }

    static final String LOCAL_ORDERS_SQL =
            """
            SELECT id,campaign_id,revision,status,fulfillment_mode,job_state,
                   manual_query_granted_total,expires_at,completed_at
            FROM fulfillment_orders WHERE id IN (:ids)
            """;

    /** 复查本页的本地订单。按主键关联，不能假定 IN 查询的返回顺序与分页顺序一致。 */
    public Map<Long, Observation> localOrders(List<Observation> page) {
        if (page.isEmpty()) return Map.of();
        var ids = page.stream().map(Observation::id).toList();
        var orders = new HashMap<Long, Observation>();
        new NamedParameterJdbcTemplate(jdbc)
                .query(
                        LOCAL_ORDERS_SQL,
                        Map.of("ids", ids),
                        row -> {
                            var order = observation(row, 0);
                            orders.put(order.id(), order);
                        });
        return orders;
    }

    /** 只用主池的即时余量决定是否追加一批，给在线请求至少留一个空闲连接。 */
    boolean hasScanHeadroom() {
        if (!(jdbc.getDataSource() instanceof HikariDataSource pool)) return false;
        var usage = pool.getHikariPoolMXBean();
        return usage != null
                && usage.getThreadsAwaitingConnection() == 0
                && usage.getIdleConnections() >= 2;
    }

    public boolean renew(Lease lease) {
        // 令牌识别执行者，原游标识别这批工作；已过期租约不能通过续租重新取得提交权。
        return jdbc.update(
                        """
                                                UPDATE reconciliation_runs SET lease_until=TIMESTAMPADD(SECOND,120,UTC_TIMESTAMP(3))
                                                WHERE id=? AND state='RUNNING' AND lease_token=? AND last_seen_id=?
                                                    AND lease_until>UTC_TIMESTAMP(3)
                                                """,
                        lease.id(),
                        lease.token(),
                        lease.cursor())
                == 1;
    }

    public boolean saveAccounting(Lease lease, Accounting accounting) {
        return jdbc.update(
                        """
                                                UPDATE reconciliation_runs SET accounting_valid=?,accounting_observed_at=?
                                                WHERE id=? AND state='RUNNING' AND lease_token=? AND last_seen_id=?
                                                    AND lease_until>UTC_TIMESTAMP(3)
                                                """,
                        accounting.valid(),
                        LocalDateTime.ofInstant(accounting.observedAt(), ZoneOffset.UTC),
                        lease.id(),
                        lease.token(),
                        lease.cursor())
                == 1;
    }

    private Accounting accounting(ResultSet r) throws SQLException {
        var valid = r.getObject("accounting_valid", Boolean.class);
        return valid == null ? null : new Accounting(valid, instant(r, "accounting_observed_at"));
    }

    public Observation order(long id) {
        return readOrder(id, false);
    }

    public Observation lockOrder(long id) {
        return readOrder(id, true);
    }

    private Observation readOrder(long id, boolean locked) {
        return jdbc
                .query(
                        "SELECT * FROM fulfillment_orders WHERE id=?"
                                + (locked ? " FOR UPDATE" : ""),
                        this::observation,
                        id)
                .stream()
                .findFirst()
                .orElseThrow(() -> new BusinessException(ErrorCode.NOT_FOUND));
    }

    private Observation observation(ResultSet r, int n) throws SQLException {
        return new Observation(
                r.getLong("id"),
                r.getLong("campaign_id"),
                r.getLong("revision"),
                r.getString("status"),
                r.getString("fulfillment_mode"),
                r.getString("job_state"),
                r.getInt("manual_query_granted_total"),
                instant(r, "expires_at"),
                instant(r, "completed_at"));
    }

    /** 提交批次前锁定并核实租约及原游标，阻止过期执行者提交扫描结果。 */
    public boolean owns(Lease lease) {
        return !jdbc.queryForList(
                        """
                                                SELECT id FROM reconciliation_runs WHERE id=? AND state='RUNNING' AND lease_token=?
                                                AND lease_until>UTC_TIMESTAMP(3) AND last_seen_id=? FOR UPDATE
                                                """,
                        lease.id(),
                        lease.token(),
                        lease.cursor())
                .isEmpty();
    }

    /** 与本批差异一同提交游标。还有订单时回到队尾，让已等待的任务先行，后到的任务排在本任务之后。 */
    public void advance(Lease lease, long cursor, int count, boolean completed) {
        // 即使 owns 已通过，写差异期间仍可能到期；更新失败抛异常，让同一事务中的差异一并回滚。
        // 同一时刻入队按 id 排序；再次入队至少推进一微秒，避免低编号连续占用相同的排序位置。
        int changed =
                jdbc.update(
                        """
                        UPDATE reconciliation_runs SET last_seen_id=?,scanned_count=scanned_count+?,state=?,
                            lease_token=NULL,lease_until=NULL,finished_at=IF(?,UTC_TIMESTAMP(3),NULL),
                            queued_at=IF(?,NULL,GREATEST(UTC_TIMESTAMP(6),
                                    TIMESTAMPADD(MICROSECOND,1,COALESCE(queued_at,cutoff_at))))
                        WHERE id=? AND state='RUNNING' AND lease_token=? AND last_seen_id=? AND lease_until>UTC_TIMESTAMP(3)
                        """,
                        cursor,
                        count,
                        completed ? "COMPLETED" : "READY",
                        completed,
                        completed,
                        lease.id(),
                        lease.token(),
                        lease.cursor());
        if (changed != 1)
            throw new IllegalStateException("Reconciliation lease expired before batch commit");
    }

    public void insertDiff(
            Lease lease,
            Observation observation,
            DifferenceClassifier.Classification result,
            long version,
            String evidence) {
        // 唯一键包含任务、订单、差异类型和双方版本；同一次观察重放不覆盖原证据。
        jdbc.update(
                """
                                                INSERT INTO reconciliation_diffs(run_id,order_id,diff_type,observed_revision,supplier_version,evidence,state)
                                                VALUES (?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE id=id
                                                """,
                lease.id(),
                observation.id(),
                result.type(),
                observation.revision(),
                version,
                evidence,
                result.state());
    }

    // 终态事务还持有订单锁。等到命令回执、流水和通知都已写入，再复核同一订单的旧差异。
    @TransactionalEventListener(phase = TransactionPhase.BEFORE_COMMIT)
    public void onTerminal(SupplierTerminal event) {
        reviewTerminal(event.orderId(), event.revision(), null);
    }

    // 查单前按页记录现有待办上界。没有待办的已完成订单不需要在提交批次时逐单加锁。
    Map<Long, Long> reviewBoundary(List<Observation> page) {
        var ids =
                page.stream()
                        .filter(order -> order.terminal() && order.mode().equals("SUPPLIER"))
                        .map(Observation::id)
                        .toList();
        if (ids.isEmpty()) return Map.of();
        var boundary = new HashMap<Long, Long>();
        new NamedParameterJdbcTemplate(jdbc)
                .query(
                        """
                SELECT order_id,MAX(id) FROM reconciliation_diffs
                WHERE order_id IN (:ids) AND state IN ('OPEN','NEEDS_RECHECK')
                GROUP BY order_id
                """,
                        Map.of("ids", ids),
                        row -> {
                            boundary.put(row.getLong(1), row.getLong(2));
                        });
        return boundary;
    }

    // 仅在扫描查单与账目均一致时补漏。与修复一样先锁订单，再读差异，防止旧扫描覆盖新观察。
    void reviewTerminal(long orderId, long revision, Long boundary) {
        if (boundary != null && lockOrder(orderId).revision() != revision) return;
        var pending =
                jdbc.query(
                        """
                SELECT id,diff_type,state,observed_revision,supplier_version,
                       evidence->>'$.supplierStatus' AS remote,evidence->>'$.voucherFingerprint' AS voucher
                FROM reconciliation_diffs
                WHERE order_id=? AND state IN ('OPEN','NEEDS_RECHECK','REVIEW_ONLY')
                """,
                        (r, n) ->
                                new PendingDifference(
                                        r.getLong("id"),
                                        r.getString("diff_type"),
                                        r.getString("state"),
                                        r.getLong("observed_revision"),
                                        r.getLong("supplier_version"),
                                        r.getString("remote"),
                                        r.getString("voucher")),
                        orderId);
        if (pending.isEmpty()) return;
        for (var diff : pending) {
            if ("REVIEW_ONLY".equals(diff.state())
                    || diff.revision() > revision
                    || (boundary == null ? diff.revision() == revision : diff.id() > boundary))
                return;
        }
        // 只读当前订单的证据链，不在终态事务内另借连接或全表扫描活动。
        var facts =
                jdbc.query(
                        """
                SELECT r.id,r.status,r.result_version,r.voucher_ref
                FROM fulfillment_orders o
                JOIN campaigns c ON c.id=o.campaign_id
                JOIN supplier_receipts r ON r.order_id=o.id AND r.id=o.last_accepted_receipt_id
                    AND r.apply_state='APPLIED' AND r.result_version=o.last_result_version
                    AND r.supplier_id=o.supplier_id AND r.request_no=o.request_no
                    AND r.product_code=o.product_code AND r.subject_ref=o.subject_ref
                JOIN stock_ledger l ON l.terminal_order_id=o.id AND l.source_receipt_id=r.id AND l.campaign_id=o.campaign_id
                JOIN stock_ledger b ON b.order_id=o.id AND b.entry_type='RESERVE' AND b.campaign_id=o.campaign_id
                LEFT JOIN user_vouchers v ON v.order_id=o.id
                LEFT JOIN redemption_records used ON used.voucher_id=v.id
                JOIN notifications n ON n.order_id=o.id AND n.user_id=o.user_id AND n.channel='IN_APP'
                    AND n.voucher_id <=> v.id
                WHERE o.id=? AND o.revision=? AND o.fulfillment_mode='SUPPLIER' AND o.job_state='DONE'
                  AND NOT EXISTS (SELECT 1 FROM supplier_receipts s WHERE s.order_id=o.id AND s.apply_state='CONFLICT')
                  AND ((o.status='FULFILLED' AND r.status='SUCCEEDED' AND l.entry_type='CONFIRM'
                        AND NOT o.late_fulfillment AND o.completed_at<o.expires_at
                        AND v.campaign_id=o.campaign_id AND v.user_id=o.user_id AND v.expires_at=o.expires_at
                        AND v.store_id <=> c.store_id AND (v.status='USED')=(used.id IS NOT NULL)
                        AND (used.id IS NULL OR used.store_id <=> v.store_id)
                        AND CAST(v.supplier_voucher_ref AS BINARY)=CAST(r.voucher_ref AS BINARY))
                    OR (o.status='FAILED' AND r.status='REJECTED' AND l.entry_type='RELEASE' AND v.id IS NULL))
                """,
                        (r, n) ->
                                new TerminalFacts(
                                        r.getLong("id"),
                                        r.getString("status"),
                                        r.getLong("result_version"),
                                        SupplierProtocol.fingerprint(r.getString("voucher_ref"))),
                        orderId,
                        revision);
        boolean matched =
                facts.size() == 1
                        && pending.stream().allMatch(diff -> diff.matches(facts.getFirst()));
        // 保留原观察字段和每条命令的固定回执。证据不符时只升级人工复核，不重做库存操作。
        jdbc.update(
                """
                UPDATE reconciliation_diffs
                SET state=?,resolved_at=IF(?,UTC_TIMESTAMP(3),NULL),
                    evidence=JSON_SET(evidence,'$.reviewRevision',?,'$.reviewReceiptId',?)
                WHERE order_id=? AND state IN ('OPEN','NEEDS_RECHECK') AND target_event_id IS NULL
                  AND diff_type IN ('AWAITING_CONFIRMATION','REMOTE_SUCCESS_LOCAL_OPEN','REMOTE_REJECT_LOCAL_RESERVED')
                  AND observed_revision<=? AND id<=?
                """,
                matched ? "RESOLVED" : "REVIEW_ONLY",
                matched,
                revision,
                facts.isEmpty() ? null : facts.getFirst().receiptId(),
                orderId,
                revision,
                boundary == null ? Long.MAX_VALUE : boundary);
    }

    private record TerminalFacts(long receiptId, String status, long version, String voucher) {}

    private record PendingDifference(
            long id,
            String type,
            String state,
            long revision,
            long supplierVersion,
            String remote,
            String voucher) {
        boolean matches(TerminalFacts facts) {
            if (supplierVersion > facts.version() || "CONFLICT".equals(remote)) return false;
            if ("REMOTE_REJECT_LOCAL_RESERVED".equals(type) || "REJECTED".equals(remote))
                return "REJECTED".equals(facts.status());
            if ("REMOTE_SUCCESS_LOCAL_OPEN".equals(type) || "SUCCEEDED".equals(remote))
                return "SUCCEEDED".equals(facts.status()) && facts.voucher().equals(voucher);
            return "AWAITING_CONFIRMATION".equals(type);
        }
    }

    public DiffDetail diff(long id, boolean lock) {
        return jdbc
                .query(
                        "SELECT * FROM reconciliation_diffs WHERE id=?"
                                + (lock ? " FOR UPDATE" : ""),
                        this::diffRow,
                        id)
                .stream()
                .findFirst()
                .orElseThrow(() -> new BusinessException(ErrorCode.NOT_FOUND));
    }

    public List<DiffDetail> diffs(long runId, long after, int size) {
        return jdbc.query(
                "SELECT * FROM reconciliation_diffs WHERE run_id=? AND id>? ORDER BY id LIMIT ?",
                this::diffRow,
                runId,
                after,
                size);
    }

    private DiffDetail diffRow(ResultSet r, int n) throws SQLException {
        return new DiffDetail(
                r.getString("id"),
                r.getString("run_id"),
                r.getString("order_id"),
                r.getString("diff_type"),
                r.getLong("observed_revision"),
                r.getLong("supplier_version"),
                r.getString("target_event_id"),
                r.getString("state"),
                r.getString("evidence"),
                instant(r, "created_at"),
                instant(r, "resolved_at"));
    }

    // 账单差异仅接受与冻结证据一致的最新查单。版本、终态或券变更后须重新对账。
    boolean matchesStatement(DiffDetail diff, long revision, ReceiptEvidence fresh) {
        var evidence = json.readTree(diff.evidence());
        if (!evidence.has("batchId")) return true;
        boolean matches =
                fresh != null
                        && revision == diff.observedRevision()
                        && Long.valueOf(diff.supplierVersion()).equals(fresh.resultVersion())
                        && fresh.status().equals(evidence.path("supplierStatus").asString())
                        && (fresh.voucherRef() == null
                                || SupplierProtocol.fingerprint(fresh.voucherRef())
                                        .equals(evidence.path("voucherFingerprint").asString()));
        if (!matches) return false;
        // 回调可能已经存证但尚未应用。执行时订单行已加锁，外键约束会阻止新回执越过该锁。
        return !jdbc.queryForObject(
                """
                SELECT EXISTS(SELECT 1 FROM supplier_receipts WHERE order_id=?
                    AND (apply_state='CONFLICT' OR (apply_state IN ('PENDING','HELD_FOR_COMMAND') AND status IN ('SUCCEEDED','REJECTED')
                        AND (status<>? OR result_version<>? OR NOT (BINARY voucher_ref <=> BINARY ?)))))
                """,
                Boolean.class,
                Long.parseLong(diff.orderId()),
                fresh.status(),
                fresh.resultVersion(),
                fresh.voucherRef());
    }

    public Optional<Command> command(String id) {
        return jdbc
                .query(
                        "SELECT command_fingerprint,result FROM repair_commands WHERE command_id=?",
                        (r, n) ->
                                new Command(
                                        r.getString(1),
                                        json.readValue(r.getString(2), RepairReceipt.class)),
                        id)
                .stream()
                .findFirst();
    }

    public void insertCommand(
            long diffId, long orderId, long operator, String fingerprint, RepairRequest request) {
        jdbc.update(
                """
                                                INSERT INTO repair_commands(command_id,diff_id,order_id,expected_revision,command_fingerprint,operation,operator_id,reason)
                                                VALUES (?,?,?,?,?,?,?,?)
                                                """,
                request.commandId().toString(),
                diffId,
                orderId,
                request.expectedRevision(),
                fingerprint,
                request.operation().name(),
                operator,
                request.reason());
    }

    /** 保存可供重复请求返回的修复回执，并同步差异处理状态。 */
    public void completeCommand(RepairReceipt receipt) {
        jdbc.update(
                "UPDATE repair_commands SET result=? WHERE command_id=?",
                json.writeValueAsString(receipt),
                receipt.commandId());
        jdbc.update(
                "UPDATE reconciliation_diffs SET state=?,resolved_at=IF(?='RESOLVED',UTC_TIMESTAMP(3),NULL) WHERE id=?",
                receipt.diffState(),
                receipt.diffState(),
                Long.parseLong(receipt.diffId()));
    }

    private static Instant instant(ResultSet r, String column) throws SQLException {
        var value = r.getObject(column, LocalDateTime.class);
        return value == null ? null : value.toInstant(ZoneOffset.UTC);
    }
}
