package com.example.voucherflow;

import com.example.voucherflow.CommitBoundaryDiagnostics.CommitWindow;
import com.example.voucherflow.QueuedClaimLoadCheck.Decision;
import com.example.voucherflow.QueuedClaimLoadCheck.Sample;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/** 主库快照和逐人提交窗口的独立交叉核验，不能替代原验收。 */
final class JointCommitEvidence {
    private JointCommitEvidence() {}

    record Edge(
            long second,
            long received,
            long doneMin,
            long doneMax,
            long outstandingMin,
            long outstandingMax,
            long unreceiptedMin,
            long unreceiptedMax) {}

    record Report(
            String verdict,
            String reason,
            Long confirmedMin,
            Long confirmedMax,
            Edge start,
            Edge end) {}

    private static Report unavailable(String reason) {
        return new Report("UNAVAILABLE", reason, null, null, null, null);
    }

    private static Report conflict(String reason) {
        return new Report("CONFLICT", reason, null, null, null, null);
    }

    static Report report(
            MixedCommitSnapshots.Report snapshots,
            boolean audited,
            long hotStartMs,
            long target,
            List<Sample> sent,
            Map<Long, Decision> decisions,
            Map<Long, Long> committed,
            Map<Long, CommitWindow> windows,
            ClockDiagnostics.Report worker,
            ClockDiagnostics.Report database) {
        if (!audited || sent.isEmpty()) return unavailable("HOT_AUDIT_INCOMPLETE");
        if (snapshots == null) return unavailable("NO_SNAPSHOTS");
        if ("CONFLICT".equals(snapshots.verdict())) return conflict("SNAPSHOTS");
        var first = snapshots.start();
        var last = snapshots.end();
        if (snapshots.confirmedMin() == null
                || snapshots.confirmedMax() == null
                || !first.bounded()
                || !last.bounded()) return unavailable("UNBOUNDED_SNAPSHOTS");
        if (worker == null
                || database == null
                || !worker.bounds().valid()
                || !database.bounds().valid()) return unavailable("INVALID_CLOCK");
        if (first.second() != 10
                || last.second() <= first.second()
                || target <= 0
                || first.clientEpochUs() != (hotStartMs + first.second() * 1000) * 1000
                || last.clientEpochUs() != (hotStartMs + last.second() * 1000) * 1000
                || first.received() > last.received()
                || snapshots.confirmedMin() != last.doneMin() - first.doneMax()
                || snapshots.confirmedMax() != last.doneMax() - first.doneMin())
            return conflict("WINDOW_MISMATCH");
        if (sent.size() != decisions.size()
                || sent.size() != committed.size()
                || sent.size() != windows.size()) return unavailable("INCOMPLETE_ROWS");

        var start = new Counts(first);
        var end = new Counts(last);
        var seen = new HashSet<Long>();
        long definite = 0, possible = 0;
        for (var sample : sent) {
            long user = sample.user();
            var decision = decisions.get(user);
            var logMs = committed.get(user);
            var window = windows.get(user);
            if (!sample.valid()
                    || decision == null
                    || !decision.usableAndOwned()
                    || logMs == null
                    || window == null) return unavailable("INCOMPLETE_ROWS");
            if (!seen.add(user)
                    || decision.user() != user
                    || sample.claimId() == null
                    || !sample.claimId().equals(decision.claimId())
                    || sample.startedMs() > sample.responseMs())
                return conflict("RECEIPT_MISMATCH");
            if (window.beforeUs() <= 0
                    || window.afterUs() < window.beforeUs()
                    || window.afterUs() / 1000 > logMs) return conflict("INVALID_COMMIT_WINDOW");

            // 使用各自的全轮最宽误差，不取偏移交集。时间截断到微秒，上界再向外加 1。
            long lower =
                    Math.max(
                            Math.max(
                                            sample.startedMs(),
                                            database.bounds().earliest(decision.decidedMs()))
                                    * 1000,
                            window.beforeUs() + worker.bounds().lowerClientOffsetMs() * 1000);
            long upper = window.afterUs() + 1 + worker.bounds().upperClientOffsetMs() * 1000;
            if (lower > upper) return conflict("INVERTED_COMMIT_WINDOW");
            start.add(sample, lower, upper);
            end.add(sample, lower, upper);
            if (lower >= first.clientEpochUs() && upper < last.clientEpochUs()) definite++;
            if (lower < last.clientEpochUs() && upper >= first.clientEpochUs()) possible++;
        }
        Edge a = start.intersect(sent.size()), b = end.intersect(sent.size());
        if (a == null || b == null) return conflict("EDGE_MISMATCH");
        long min = Math.max(definite, b.doneMin - a.doneMax);
        long max = Math.min(possible, b.doneMax - a.doneMin);
        if (min > max) return conflict("INTERVAL_MISMATCH");
        String verdict =
                min >= target && b.outstandingMax <= a.outstandingMin
                        ? "CONFIRMED"
                        : max < target || b.outstandingMin > a.outstandingMax
                                ? "SHORTFALL"
                                : "INCONCLUSIVE";
        return new Report(verdict, null, min, max, a, b);
    }

    private static final class Counts {
        private final MixedCommitSnapshots.Edge snapshot;
        private long received, lowOutstanding, highOutstanding, lowUnreceipted, highUnreceipted;

        Counts(MixedCommitSnapshots.Edge snapshot) {
            this.snapshot = snapshot;
        }

        void add(Sample sample, long lower, long upper) {
            long at = snapshot.clientEpochUs();
            if (sample.responseMs() * 1000 < at) {
                received++;
                if (lower >= at) lowOutstanding++;
                if (upper >= at) highOutstanding++;
            } else {
                if (upper < at) lowUnreceipted++;
                if (lower < at) highUnreceipted++;
            }
        }

        Edge intersect(long total) {
            if (received != snapshot.received()
                    || snapshot.doneMin() < 0
                    || snapshot.doneMax() > total
                    || snapshot.outstandingMin() < 0
                    || snapshot.outstandingMax() > received) return null;
            long oMin = Math.max(snapshot.outstandingMin(), lowOutstanding);
            long oMax = Math.min(snapshot.outstandingMax(), highOutstanding);
            // 完成数 = 已收回执 − 已收但未提交 + 已提交但尚未收到回执。
            long dMin = Math.max(snapshot.doneMin(), received - oMax + lowUnreceipted);
            long dMax = Math.min(snapshot.doneMax(), received - oMin + highUnreceipted);
            oMin = Math.max(oMin, received + lowUnreceipted - dMax);
            oMax = Math.min(oMax, received + highUnreceipted - dMin);
            long uMin = Math.max(lowUnreceipted, dMin + oMin - received);
            long uMax = Math.min(highUnreceipted, dMax + oMax - received);
            if (dMin > dMax || oMin > oMax || uMin > uMax) return null;
            return new Edge(snapshot.second(), received, dMin, dMax, oMin, oMax, uMin, uMax);
        }
    }
}
