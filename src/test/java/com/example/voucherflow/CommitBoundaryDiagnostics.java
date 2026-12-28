package com.example.voucherflow;

import com.example.voucherflow.QueuedClaimLoadCheck.Decision;
import com.example.voucherflow.QueuedClaimLoadCheck.Sample;
import com.example.voucherflow.QueuedClaimLoadCheck.ThroughputSegment;
import java.util.List;
import java.util.Map;

/** Independent audit of the sustained interval. None of these estimates feed the milestone. */
final class CommitBoundaryDiagnostics {
    private CommitBoundaryDiagnostics() {}

    record CommitWindow(long beforeUs, long afterUs) {}

    record Outstanding(long definite, long possible) {}

    record Estimate(long committedMin, long committedMax, Outstanding start, Outstanding end) {}

    record Report(
            boolean clockValid,
            int issuedRows,
            int missingEvidence,
            int windowRows,
            int invalidWindows,
            Boolean gateMatches,
            Estimate original,
            Estimate workerMicros,
            Estimate commonOffsetSensitivity) {}

    private record Offset(long lowerUs, long upperUs) {
        static Offset outer(ClockDiagnostics.Report clock) {
            return new Offset(
                    clock.bounds().lowerClientOffsetMs() * 1000,
                    clock.bounds().upperClientOffsetMs() * 1000);
        }

        // Conditional only: all retained readings would have to share a constant offset.
        static Offset common(ClockDiagnostics.Report clock) {
            long lower =
                    clock.phases().values().stream()
                            .mapToLong(ClockDiagnostics.Range::maxLowerMs)
                            .max()
                            .orElseThrow();
            long upper =
                    clock.phases().values().stream()
                            .mapToLong(ClockDiagnostics.Range::minUpperMs)
                            .min()
                            .orElseThrow();
            return new Offset(lower * 1000, upper * 1000);
        }
    }

    static Report report(
            ThroughputSegment interval,
            long hotStartMs,
            List<Sample> sent,
            Map<Long, Decision> decisions,
            Map<Long, Long> committed,
            Map<Long, CommitWindow> windows,
            ClockDiagnostics.Report worker,
            ClockDiagnostics.Report database) {
        boolean valid = worker.bounds().valid() && database.bounds().valid();
        Offset commit = valid ? Offset.outer(worker) : null;
        Offset db = valid ? Offset.outer(database) : null;
        Offset sharedCommit = valid ? Offset.common(worker) : null;
        Offset sharedDb = valid ? Offset.common(database) : null;
        long start = (hotStartMs + interval.second() * 1000L) * 1000L;
        long end = start + interval.durationSeconds() * 1_000_000L;
        var original = new Counts(start, end);
        var refined = new Counts(start, end);
        var sensitivity = new Counts(start, end);
        int issued = 0, missing = 0, covered = 0, invalid = 0;
        for (var sample : sent) {
            Decision decision = decisions.get(sample.user());
            if (decision == null || !decision.usableAndOwned()) {
                if (sample.valid()) missing++;
                continue;
            }
            issued++;
            Long logMs = committed.get(sample.user());
            if (logMs == null) {
                missing++;
                continue;
            }
            CommitWindow window = windows.get(sample.user());
            // The marker is logged by this worker after the transaction returned.
            if (window != null
                    && (window.beforeUs <= 0
                            || window.beforeUs > window.afterUs
                            || window.afterUs / 1000 > logMs)) {
                invalid++;
                window = null;
            }
            if (window != null) covered++;
            if (!valid) continue;

            long decisionUs = decision.decidedMs() * 1000;
            long logUpperUs = (logMs + 1) * 1000;
            original.add(sample, decisionUs + db.lowerUs, logUpperUs + commit.upperUs);
            refined.addWindow(sample, decisionUs + db.lowerUs, logUpperUs, window, commit);
            sensitivity.addWindow(
                    sample, decisionUs + sharedDb.lowerUs, logUpperUs, window, sharedCommit);
        }
        if (!valid || missing != 0 || original.inverted)
            return new Report(valid, issued, missing, covered, invalid, null, null, null, null);
        var base = original.estimate();
        boolean matches =
                base.committedMin == interval.committed()
                        && base.start.definite == interval.outstandingAtStart()
                        && base.end.possible == interval.outstandingAtEnd();
        return new Report(
                true,
                issued,
                missing,
                covered,
                invalid,
                matches,
                base,
                covered == 0 ? null : refined.estimate(),
                sensitivity.estimate());
    }

    private static final class Counts {
        final long start, end;
        long committedMin, committedMax, startMin, startMax, endMin, endMax;
        boolean inverted;

        Counts(long start, long end) {
            this.start = start;
            this.end = end;
        }

        void addWindow(
                Sample sample, long lower, long logUpperUs, CommitWindow window, Offset worker) {
            if (window == null) {
                add(sample, lower, logUpperUs + worker.upperUs);
                return;
            }
            // Each worker instant was truncated to microseconds. Round the upper end outwards.
            add(
                    sample,
                    Math.max(lower, window.beforeUs + worker.lowerUs),
                    window.afterUs + 1 + worker.upperUs);
        }

        void add(Sample sample, long lower, long upper) {
            if (lower > upper) inverted = true;
            if (lower >= start && upper < end) committedMin++;
            if (lower < end && upper >= start) committedMax++;
            if (!sample.valid()) return;
            long responseUs = sample.responseMs() * 1000;
            if (responseUs < start) {
                if (lower >= start) startMin++;
                if (upper >= start) startMax++;
            }
            if (responseUs < end) {
                if (lower >= end) endMin++;
                if (upper >= end) endMax++;
            }
        }

        Estimate estimate() {
            if (inverted) return null;
            return new Estimate(
                    committedMin,
                    committedMax,
                    new Outstanding(startMin, startMax),
                    new Outstanding(endMin, endMax));
        }
    }
}
