package com.example.voucherflow.queue;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.slf4j.LoggerFactory;

/** 只在入口诊断中标记当前数据库调用，实际借连接的起止由独立热门 API 的测试探针记录。 */
public final class InboxBorrowTiming {
    private static final ThreadLocal<InboxBorrowTiming> active = new ThreadLocal<>();
    private final Timer success;
    private final Timer failure;
    private final boolean enabled;

    InboxBorrowTiming(MeterRegistry metrics, String role) {
        String name = "vf.claim.inbox.admission.borrow." + role;
        success = metrics.timer(name + ".ok");
        failure = metrics.timer(name + ".error");
        enabled = LoggerFactory.getLogger("vf.load.inboxBatch").isDebugEnabled();
    }

    <T> T measure(Supplier<T> action) {
        if (!enabled) return action.get();
        active.set(this);
        try {
            return action.get();
        } finally {
            active.remove();
        }
    }

    public static InboxBorrowTiming current() {
        return active.get();
    }

    public void borrowed(boolean ok, long nanos) {
        (ok ? success : failure).record(nanos, TimeUnit.NANOSECONDS);
    }
}
