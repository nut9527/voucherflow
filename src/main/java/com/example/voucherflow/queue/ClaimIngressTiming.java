package com.example.voucherflow.queue;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Arrays;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/** 仅在启动入口诊断时采集请求各阶段，同主机压测可按活动、用户对齐客户端时刻。 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 1)
public class ClaimIngressTiming extends OncePerRequestFilter {
    public enum Stage {
        FILTER,
        CONTROLLER,
        MODE_READY,
        ADMITTED,
        DETAIL_READY,
        RESERVE_START,
        RESERVED,
        BROKER_ACK,
        CONFIRMED,
        RESPONSE,
        INBOX_START,
        INBOX_COMMITTED,
        QUEUE_FULL_CHECK,
        QUEUE_FULL_CHECKED,
        QUEUE_FULL_BORROW,
        QUEUE_FULL_BORROWED
    }

    private static final Logger log = LoggerFactory.getLogger("vf.load.claimIngress");
    private static final ThreadLocal<Sample> active = new ThreadLocal<>();

    private static final class Sample {
        long campaign;
        long user;
        final long[] times = new long[Stage.values().length];
        final ReceiptTiming response;

        Sample(HttpServletResponse response) {
            this.response = new ReceiptTiming(response);
        }
    }

    public static void mark(Stage stage) {
        if (!log.isDebugEnabled()) return;
        var sample = active.get();
        if (sample == null) return;
        sample.times[stage.ordinal()] = System.currentTimeMillis();
        if (stage == Stage.INBOX_COMMITTED) sample.response.begin();
    }

    static ReceiptTiming receipt() {
        if (!log.isDebugEnabled()) return null;
        var sample = active.get();
        return sample != null && sample.response.started() ? sample.response : null;
    }

    public static boolean timingReceipt() {
        return receipt() != null;
    }

    public static void renewal(long start, long end) {
        if (!log.isDebugEnabled()) return;
        var sample = active.get();
        if (sample != null) sample.response.renewal(start, end);
    }

    static void resumed(long committed, long notified, long resumed, long logStart, long logEnd) {
        var sample = active.get();
        if (sample != null) sample.response.resumed(committed, notified, resumed, logStart, logEnd);
    }

    public static void hashWrite(long start, long sent, long callback, long end, boolean timeout) {
        var timing = receipt();
        if (timing != null) timing.hashWrite(start, sent, callback, end, timeout);
    }

    public enum SessionOperation {
        ACQUIRE,
        EXISTS,
        HASH_WRITE,
        EXPIRE,
        SCRIPT
    }

    public enum SessionFailure {
        TIMEOUT,
        CONNECTION,
        INVALIDATED,
        DATA_ACCESS,
        OTHER
    }

    public static void sessionOperation(SessionOperation operation, long elapsedNanos) {
        var timing = receipt();
        if (timing != null) timing.sessionOperation(operation, elapsedNanos);
    }

    public static void sessionSaved(long elapsedNanos) {
        var timing = receipt();
        if (timing != null) timing.sessionSaved(elapsedNanos);
    }

    public static void sessionSaveFailed(
            SessionOperation operation, SessionFailure cause, long operationNanos, long saveNanos) {
        var timing = receipt();
        if (timing != null) timing.sessionSaveFailed(operation, cause, operationNanos, saveNanos);
    }

    public static void responseBuilt() {
        var timing = receipt();
        if (timing != null) timing.built();
    }

    /** 只采集本地队满后首次回查的借连接，排除其他 SQL 和重复提交的等待者。 */
    public static boolean awaitingQueueFullConnection() {
        if (!log.isDebugEnabled()) return false;
        var sample = active.get();
        return sample != null
                && sample.times[Stage.QUEUE_FULL_CHECK.ordinal()] != 0
                && sample.times[Stage.QUEUE_FULL_CHECKED.ordinal()] == 0
                && sample.times[Stage.QUEUE_FULL_BORROW.ordinal()] == 0;
    }

    public static void identify(long campaign, long user) {
        if (!log.isDebugEnabled()) return;
        var sample = active.get();
        if (sample != null) {
            sample.campaign = campaign;
            sample.user = user;
        }
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        if (!log.isDebugEnabled() || !"POST".equals(request.getMethod())) return true;
        String path = request.getRequestURI();
        return !path.endsWith("/claim") || !path.contains("/api/campaigns/");
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        var sample = new Sample(response);
        active.set(sample);
        boolean completed = false;
        try {
            mark(Stage.FILTER);
            chain.doFilter(request, sample.response);
            completed = true;
        } finally {
            long end = System.nanoTime();
            active.remove();
            sample.times[Stage.RESPONSE.ordinal()] = System.currentTimeMillis();
            if (sample.user != 0) {
                int status = response.getStatus();
                String prefix = sample.response.prefix(end, completed, status);
                log.debug(
                        "{}{}VF_CLAIM_ROUTE {} {} {} {}",
                        sample.response.timeline(),
                        prefix,
                        sample.campaign,
                        sample.user,
                        status,
                        Arrays.toString(sample.times));
            }
        }
    }
}
