package com.example.voucherflow.infrastructure;

import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.protection.AdmissionException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 门店压测专用。仅跟踪同线程直领调用，重试累加，事务时间包含事务内借连接。 */
public final class DirectClaimTiming {
    private static final Logger log = LoggerFactory.getLogger("vf.load.directClaim");
    private static final ThreadLocal<DirectClaimTiming> active = new ThreadLocal<>();

    private final long startMs = System.currentTimeMillis();
    private long waitNanos;
    private long heldNanos;
    private long acquireNanos;
    private long txNanos;
    private int acquires;
    private int attempts;
    private int activeConnections = -1, waiting = -1;
    private long connectionId = -1;
    private long campaign, lookup, stock, orders, ledger, vouchers, notifications, other;
    private long commitStart, commitEnd, commit, tail;

    private DirectClaimTiming() {}

    public static DirectClaimTiming current() {
        return log.isDebugEnabled() ? active.get() : null;
    }

    public static <T> T observe(FulfillmentMode mode, Supplier<T> claim) {
        if (!log.isDebugEnabled() || active.get() != null) return claim.get();
        var sample = new DirectClaimTiming();
        active.set(sample);
        String outcome = "error";
        try {
            T result = claim.get();
            outcome = "ok";
            return result;
        } catch (AdmissionException ex) {
            if (ex.status() == 429) outcome = "rejected";
            throw ex;
        } finally {
            active.remove();
            sample.write(mode == FulfillmentMode.LOCAL ? "direct" : "supplier", outcome);
        }
    }

    private void write(String route, String outcome) {
        log.debug(
                "VF_DIRECT_CLAIM {} {} {} {} {} {} {} {} {}",
                startMs,
                route,
                outcome,
                waitNanos,
                heldNanos,
                acquireNanos,
                txNanos,
                acquires,
                attempts);
        log.debug(
                "VF_DIRECT_STAGE_NS {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {}",
                startMs,
                route,
                outcome,
                waitNanos,
                heldNanos,
                acquireNanos,
                txNanos,
                acquires,
                attempts,
                activeConnections,
                waiting,
                campaign,
                lookup,
                stock,
                orders,
                ledger,
                vouchers,
                notifications,
                other,
                commit,
                tail,
                connectionId);
    }

    void pool(int busy, int pending) {
        activeConnections = Math.max(activeConnections, busy);
        waiting = Math.max(waiting, pending);
    }

    // Connector/J 是运行时依赖。读取首个连接握手时的线程号，避免额外查询。
    void firstConnection(Connection connection) {
        if (acquires != 1) return;
        try {
            var type = Class.forName("com.mysql.cj.jdbc.JdbcConnection");
            if (connection.isWrapperFor(type))
                connectionId = (long) type.getMethod("getId").invoke(connection.unwrap(type));
        } catch (ReflectiveOperationException | SQLException ignored) {
            // 其他驱动或代理不提供 MySQL 线程号。
        }
    }

    void statement(String id, long nanos) {
        switch (id.substring(id.lastIndexOf('.', id.lastIndexOf('.') - 1) + 1)) {
            case "CampaignMapper.shareById", "CampaignMapper.shareForDirectClaim" ->
                    campaign += nanos;
            case "OrderMapper.findByCampaignAndUser" -> lookup += nanos;
            case "InventoryMapper.issueLocal",
                            "InventoryMapper.remainingBucket",
                            "InventoryMapper.reserve" ->
                    stock += nanos;
            case "OrderMapper.insert" -> orders += nanos;
            case "LedgerMapper.insert",
                            "LocalIssueMapper.insertLedger",
                            "LocalIssueMapper.writeLedger" ->
                    ledger += nanos;
            case "LocalIssueMapper.insertSingleVoucher", "LocalIssueMapper.writeSingleVoucher" ->
                    vouchers += nanos;
            case "LocalIssueMapper.insertNotifications", "LocalIssueMapper.writeNotifications" ->
                    notifications += nanos;
            default -> other += nanos;
        }
    }

    void beforeCommit(long now) {
        commitStart = now;
    }

    void afterCommit(long now) {
        commit += now - commitStart;
        commitEnd = now;
    }

    public void waited(long nanos) {
        waitNanos += nanos;
    }

    public void held(long nanos) {
        heldNanos += nanos;
    }

    void borrowed(long nanos) {
        acquireNanos += nanos;
        acquires++;
    }

    public void transaction(long nanos) {
        if (commitEnd != 0) {
            tail += System.nanoTime() - commitEnd;
            commitEnd = 0;
        }
        txNanos += nanos;
        attempts++;
    }
}
