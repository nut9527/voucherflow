package com.example.voucherflow.reconciliation;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.common.PageQuery;
import com.example.voucherflow.common.PageResult;
import com.example.voucherflow.fulfillment.FulfillmentProperties;
import com.example.voucherflow.fulfillment.supplier.HttpSupplierClient;
import com.example.voucherflow.fulfillment.supplier.SupplierProtocol;
import com.example.voucherflow.fulfillment.supplier.SupplierProtocol.IssueRequest;
import com.example.voucherflow.fulfillment.supplier.SupplierProtocol.Result;
import com.example.voucherflow.reconciliation.ReconciliationDtos.Batch;
import com.example.voucherflow.reconciliation.ReconciliationDtos.Finding;
import com.example.voucherflow.reconciliation.SupplierStatementStore.Local;
import com.example.voucherflow.reconciliation.SupplierStatementStore.Match;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Objects;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

/** 导入完整且校验通过的账单后再查证。网络调用不持有数据库连接，导入和查证都按批次游标提交。 */
@Service
public class SupplierStatementService {
    private final SupplierStatementStore store;
    private final FulfillmentProperties route;
    private final ReconciliationProperties config;
    private final HttpSupplierClient client;
    private final TransactionTemplate tx;
    private final ReconciliationStore reconciliation;
    private final ObjectMapper json;

    public SupplierStatementService(
            SupplierStatementStore store,
            FulfillmentProperties route,
            ReconciliationProperties config,
            HttpSupplierClient client,
            TransactionTemplate tx,
            ReconciliationStore reconciliation,
            ObjectMapper json) {
        this.store = store;
        this.route = route;
        this.config = config;
        this.client = client;
        this.tx = tx;
        this.reconciliation = reconciliation;
        this.json = json;
    }

    Batch create(String id, long from, long until, long operator) {
        if (from < 0
                || until <= from
                || until > reconciliation.now().toEpochMilli()
                || until - from > Duration.ofDays(31).toMillis())
            throw new BusinessException(ErrorCode.VALIDATION_ERROR);
        if (!route.isEnabled()) throw new BusinessException(ErrorCode.SYSTEM_BUSY);
        return tx.execute(
                s ->
                        store.create(
                                id,
                                route.getSupplierId(),
                                route.getContractVersion(),
                                from,
                                until,
                                operator));
    }

    Batch detail(String id) {
        return store.batch(id, false);
    }

    PageResult<Finding> diffs(String id, PageQuery query) {
        detail(id);
        return PageResult.of(
                store.diffs(id, query.afterId(), query.size() + 1), query.size(), Finding::id);
    }

    Batch advance(String id, long operator) {
        Batch batch = detail(id);
        if (batch.state().equals("COMPLETED") || batch.state().equals("INVALID")) return batch;
        if (!route.isEnabled()
                || !batch.supplierId().equals(route.getSupplierId())
                || !batch.contractVersion().equals(route.getContractVersion()))
            throw new BusinessException(ErrorCode.SYSTEM_BUSY);
        try {
            if (batch.state().equals("IMPORTING")) {
                var page =
                        client.statement(
                                id,
                                batch.fromMs(),
                                batch.untilMs(),
                                batch.lastLine(),
                                config.getStatementPageSize());
                return tx.execute(s -> store.append(batch, page, config.getStatementGraceMs()));
            }
            // 宽限期起止均用主库时钟，跨实例续跑不依赖应用主机的时钟偏差。
            if (batch.state().equals("WAITING") && batch.checkAfter().isAfter(reconciliation.now()))
                return batch;
            return check(batch, operator);
        } catch (HttpSupplierClient.Unavailable unavailable) {
            // 整页无法验证时不推进导入游标。
            throw new BusinessException(ErrorCode.SYSTEM_BUSY);
        }
    }

    private record Checked(Match match, boolean candidate, Result live) {}

    private Batch check(Batch batch, long operator) {
        int limit = config.getStatementPageSize();
        var page = store.page(batch, limit + 1);
        var checked = new ArrayList<Checked>();
        // 页面中异常很多时按次限流，避免一次管理员请求串行等待上百次查单。
        int lookups = 0;
        for (var match : page) {
            if (checked.size() == limit) break;
            Result live = null;
            boolean candidate =
                    match.copies() != 1
                            || !match.remote().terminal()
                            || difference(match.frozen(), match.remote()) != null;
            if (candidate) {
                if (lookups++ == 3) break;
                var local = match.frozen();
                var request =
                        local == null
                                ? new IssueRequest(
                                        match.requestNo(),
                                        match.remote().productCode(),
                                        match.remote().subjectRef())
                                : new IssueRequest(
                                        match.requestNo(), local.productCode(), local.subjectRef());
                try {
                    live = client.call(request, "QUERY");
                } catch (HttpSupplierClient.Unavailable unavailable) {
                    // 单笔错号或无响应不能卡住整批。保留冻结证据，缺少补查结果时只供人工复核。
                    if (Thread.currentThread().isInterrupted()) throw unavailable;
                }
            }
            checked.add(new Checked(match, candidate, live));
        }
        return tx.execute(
                s -> {
                    var current = store.batch(batch.batchId(), true);
                    if (!current.equals(batch)) return current;
                    int count = 0;
                    long cursor = batch.checkCursor();
                    for (var row : checked) {
                        cursor = row.match().id();
                        if (row.candidate() && report(batch, row, operator)) count++;
                    }
                    store.advance(
                            batch, cursor, checked.size(), count, checked.size() == page.size());
                    return store.batch(batch.batchId(), false);
                });
    }

    // 在查单后按当前本地状态重新判定，回调已经追平时不派单。账单终态与查单不一致时仅供人工复核。
    private boolean report(Batch batch, Checked checked, long operator) {
        var m = checked.match();
        var current = store.lockCurrent(batch, m.requestNo());
        var live = checked.live();
        String type;
        if (m.copies() > 1) type = "DUPLICATE";
        else if (live == null) type = "UNVERIFIED";
        else if (m.remote() != null && m.remote().terminal() && !m.remote().equals(live))
            type = "EVIDENCE_CONFLICT";
        else type = difference(current, live);
        if (type == null) return false;
        var audit = new LinkedHashMap<String, Object>();
        audit.put("batchId", batch.batchId());
        audit.put("checksum", batch.checksum());
        audit.put("firstLine", m.firstLine() == 0 ? null : m.firstLine());
        audit.put("copies", m.copies());
        audit.put("frozenStatus", m.frozen() == null ? null : m.frozen().status());
        audit.put("frozenRevision", m.frozen() == null ? null : m.frozen().revision());
        audit.put("statementStatus", m.remote() == null ? null : m.remote().status());
        audit.put("localStatus", current == null ? null : current.status());
        audit.put("observedRevision", current == null ? null : current.revision());
        audit.put("supplierStatus", live == null ? "UNAVAILABLE" : live.status());
        if (live != null) {
            audit.put("resultVersion", live.resultVersion());
            audit.put("resultHash", SupplierProtocol.resultHash(live));
            if (live.voucherRef() != null)
                audit.put("voucherFingerprint", SupplierProtocol.fingerprint(live.voucherRef()));
        }
        if (current != null && current.voucherRef() != null)
            audit.put(
                    "localVoucherFingerprint", SupplierProtocol.fingerprint(current.voucherRef()));
        String evidence = json.writeValueAsString(audit);
        Long repair = null;
        // 只有原始终态和补查完全一致、原订单未被回调推进时，才接入已有修复预览。
        if (("LATE_SUCCESS".equals(type) || "REMOTE_REJECT_LOCAL_RESERVED".equals(type))
                && current != null
                && current.equals(m.frozen())
                && live.equals(m.remote())
                && (current.status().equals("PENDING") || current.status().equals("UNKNOWN"))) {
            repair = store.openRepair(current, type, live.resultVersion(), evidence);
        }
        store.record(batch, m, current, type, evidence, repair, operator);
        return true;
    }

    private static String difference(Local local, Result remote) {
        if (local == null) return "REMOTE_ONLY";
        if (remote == null || "NOT_FOUND".equals(remote.status())) return "LOCAL_ONLY";
        if (!Objects.equals(local.productCode(), remote.productCode())
                || !Objects.equals(local.subjectRef(), remote.subjectRef()))
            return "EVIDENCE_CONFLICT";
        boolean fulfilled = "FULFILLED".equals(local.status());
        boolean failed = "FAILED".equals(local.status());
        boolean success = "SUCCEEDED".equals(remote.status());
        boolean rejected = "REJECTED".equals(remote.status());
        if ((fulfilled && rejected) || (failed && success)) return "TERMINAL_CONFLICT";
        if (fulfilled && success && !Objects.equals(local.voucherRef(), remote.voucherRef()))
            return "VOUCHER_MISMATCH";
        if ((fulfilled || failed)
                && (!remote.terminal()
                        || !Objects.equals(local.lastVersion(), remote.resultVersion())))
            return "EVIDENCE_CONFLICT";
        if (success && (!fulfilled || local.late())) return "LATE_SUCCESS";
        if (rejected && !failed) return "REMOTE_REJECT_LOCAL_RESERVED";
        return null;
    }
}
