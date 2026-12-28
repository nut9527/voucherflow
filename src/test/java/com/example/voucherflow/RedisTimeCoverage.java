package com.example.voucherflow;

import com.example.voucherflow.CommitClockEvidence.Bounds;
import com.example.voucherflow.CommitClockEvidence.Phase;
import com.example.voucherflow.CommitClockEvidence.Sample;
import java.util.concurrent.TimeUnit;

/** 用连续 TIME 调用包围两个采样之间的事件，不假定整轮偏移恒定，也不做中点插值。 */
final class RedisTimeCoverage {
    private static final long MS = 1_000_000L;
    private static final long MAX_SPAN = TimeUnit.MILLISECONDS.toNanos(250);
    private long firstAfter, lastBefore, lastAfter, lastUs;
    private long lower = Long.MAX_VALUE, upper = Long.MIN_VALUE, widest;
    private Sample previous;
    private int count;
    private String error;

    // 所有读串行使用同一连接。单次超时或者断连都不能成为备用校时证据。
    void add(long before, long after, Long us) {
        if (error != null) return;
        if (us == null || us <= 0 || after < before || after - before > 50 * MS) {
            error = "INVALID_READING";
            return;
        }
        var current = Sample.of(Phase.DURING, before, after, us);
        if (previous == null) {
            firstAfter = after;
        } else {
            widest = Math.max(widest, after - lastBefore);
            if (before < lastAfter || us <= lastUs) error = "NON_MONOTONIC";
            else if (widest > MAX_SPAN) error = "GAP";
            else if (current.lowerOffsetMs() > previous.upperOffsetMs()
                    || current.upperOffsetMs() < previous.lowerOffsetMs()) error = "CLOCK_STEP";
            // 在两次 TIME 之间，来源时间在 [上次读数, 本次读数]，
            // 客户端时刻在 [上次开始, 本次结束]。向外取整，保留整轮最宽边界。
            lower = Math.min(lower, Math.floorDiv(lastBefore, MS) - Math.ceilDiv(us, 1000));
            upper = Math.max(upper, Math.ceilDiv(after, MS) - Math.floorDiv(lastUs, 1000));
        }
        lastBefore = before;
        lastAfter = after;
        lastUs = us;
        previous = current;
        count++;
    }

    record Report(
            String model,
            int readings,
            long maxSpanNs,
            long leadNs,
            long tailNs,
            Long lowerMs,
            Long upperMs,
            String error,
            Bounds effective) {}

    Report report(ClockDiagnostics.Report strict, long startNs, long endNs) {
        var original = strict.bounds();
        String issue = error;
        if (issue == null
                && (count < 2 || startNs >= endNs || firstAfter > startNs || lastBefore < endNs))
            issue = "INCOMPLETE_COVERAGE";
        if (issue == null
                && (original.beforeSamples() == 0
                        || original.duringSamples() == 0
                        || original.afterSamples() == 0)) issue = "MISSING_PHASE";
        boolean use = !original.valid() && strict.firstConflict() != null && issue == null;
        var effective =
                use
                        ? new Bounds(
                                true,
                                original.source(),
                                original.sampleCount(),
                                original.beforeSamples(),
                                original.duringSamples(),
                                original.afterSamples(),
                                lower,
                                upper)
                        : original;
        return new Report(
                use ? "bracket" : "fixed",
                count,
                widest,
                startNs - firstAfter,
                lastBefore - endNs,
                issue == null ? lower : null,
                issue == null ? upper : null,
                issue,
                effective);
    }
}
