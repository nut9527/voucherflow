package com.example.voucherflow.queue;

import java.util.Queue;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 仅在压测时为每次受理事务创建。分段使用单调时钟，墙钟只用于对齐窗口。 */
public final class InboxBatchTiming implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger("vf.load.inboxBatch");
    private static final ThreadLocal<InboxBatchTiming> active = new ThreadLocal<>();
    private static final ThreadLocal<String> previousLog = ThreadLocal.withInitial(() -> "");
    private final long epochMs = System.currentTimeMillis();
    private final long start = System.nanoTime();
    private long previous = start;
    private long begin = -1, existing = -1, campaign = -1, lockSlots = -1, occupy = -1, insert = -1;
    private long finish = -1, total = -1;
    private long jdbcCommit = -1, restoreAutoCommit = -1, connectionClose = -1;
    private long connectionId = -1, occupyStart = -1, finishStart = -1;
    private long commitStart = -1, restoreStart = -1, closeStart = -1;

    private InboxBatchTiming() {}

    static void timeout(UUID claimId, boolean withdrawn) {
        if (log.isDebugEnabled())
            log.debug("VF_INBOX_TIMEOUT {} {} {}", System.currentTimeMillis(), claimId, withdrawn);
    }

    record Take(long takenNanos, int depth) {}

    // 取出首笔后、首次 drain 前的剩余队深。并发入队与两次读数之间没有原子性保证。
    static Take take(Queue<?> queue) {
        return log.isDebugEnabled() ? new Take(System.nanoTime(), queue.size()) : null;
    }

    static InboxBatchTiming start() {
        if (!log.isDebugEnabled()) return null;
        var timing = new InboxBatchTiming();
        active.set(timing);
        return timing;
    }

    /** 压测连接池借出连接时关联本次尝试。回滚后重新查库、重试均在此作用域之外。 */
    public static InboxBatchTiming current() {
        return active.get();
    }

    public void connected(long id) {
        connectionId = id;
    }

    public void commit(long from, long to) {
        commitStart = from - start;
        jdbcCommit = to - from;
    }

    public void restore(long from, long to) {
        restoreStart = from - start;
        restoreAutoCommit = to - from;
    }

    public void returned(long from, long to) {
        closeStart = from - start;
        connectionClose = to - from;
    }

    @Override
    public void close() {
        // 失败时也要计时到事务退栈，排除后续回查与下一次重试。
        total = System.nanoTime() - start;
        active.remove();
    }

    private long elapsed() {
        long now = System.nanoTime();
        long duration = now - previous;
        previous = now;
        return duration;
    }

    void began() {
        begin = elapsed();
    }

    void checkedExisting() {
        existing = elapsed();
    }

    void checkedCampaign() {
        campaign = elapsed();
    }

    void lockedSlots() {
        lockSlots = elapsed();
    }

    void beforeOccupy() {
        previous = System.nanoTime();
        occupyStart = previous - start;
    }

    void occupied() {
        occupy = elapsed();
    }

    void inserted() {
        insert = elapsed();
    }

    void beforeCommit() {
        previous = System.nanoTime();
        finishStart = previous - start;
    }

    void committed() {
        finish = elapsed();
        total = previous - start;
    }

    long totalNanos() {
        return total;
    }

    // 无 JDBC 探针时不以事务模板退出时间替代实际提交返回。
    long commitReturnedAt() {
        return jdbcCommit < 0 ? 0 : start + commitStart + jdbcCommit;
    }

    void write(
            long campaignId,
            int attempt,
            String outcome,
            int rows,
            String waits,
            String claimIds,
            Take take) {
        if (!log.isDebugEnabled()) return;
        // 日志返回时才知道耗时。随同一写线程的下一条输出，重试时仍按原事务起点配对。
        String prefix = previousLog.get();
        long from = System.nanoTime();
        log.debug(
                "{}VF_INBOX_BATCH {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} trace {} {} {} {} {} {} {} {} take {} {} {}",
                prefix,
                campaignId,
                epochMs,
                attempt,
                outcome,
                rows,
                begin,
                existing,
                campaign,
                lockSlots,
                occupy,
                insert,
                finish,
                total,
                jdbcCommit,
                restoreAutoCommit,
                connectionClose,
                waits,
                Thread.currentThread().getName(),
                connectionId,
                occupyStart,
                finishStart,
                commitStart,
                restoreStart,
                closeStart,
                claimIds,
                take == null ? -1 : take.takenNanos(),
                take == null ? -1 : take.depth(),
                start);
        long to = System.nanoTime();
        previousLog.set("VF_PREV_BATCH_NS " + start + " " + from + " " + to + " ");
    }
}
