package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.CommitBoundaryDiagnostics.CommitWindow;
import com.example.voucherflow.CommitBoundaryDiagnostics.Estimate;
import com.example.voucherflow.CommitBoundaryDiagnostics.Outstanding;
import com.example.voucherflow.QueuedClaimLoadCheck.Decision;
import com.example.voucherflow.QueuedClaimLoadCheck.PendingSample;
import com.example.voucherflow.QueuedClaimLoadCheck.Sample;
import com.example.voucherflow.QueuedClaimLoadCheck.ThroughputSegment;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class CommitBoundaryDiagnosticsTest {
    private static Sample receipt(long user, long responseMs) {
        return new Sample(
                null, user, 0, 0, responseMs, 202, true, "OK", null, null, null, null, 0, 0, 0);
    }

    private static Decision issued(long user, long decidedMs) {
        return new Decision(user, null, null, null, null, 0, decidedMs, true, null, 0, null);
    }

    private static ClockDiagnostics.Report clock(int spreadMs) {
        var c = new ClockDiagnostics();
        long spread = spreadMs * 1_000_000L;
        c.redis(CommitClockEvidence.Phase.BEFORE, 0, spread, 0L, false);
        c.redis(CommitClockEvidence.Phase.DURING, spread, 2 * spread, 2 * spread / 1000, false);
        c.redis(CommitClockEvidence.Phase.AFTER, 3 * spread, 3 * spread, 3 * spread / 1000, false);
        return c.report("test", 0);
    }

    @Test
    void comparesOriginalAndWorkerWindowsWithoutChangingTheGate() {
        var interval = new ThroughputSegment(10, 40, 3, 2, 0L, 0L, 2L, 0, 0);
        var clock = clock(0);
        var report =
                CommitBoundaryDiagnostics.report(
                        interval,
                        0,
                        List.of(receipt(1, 9_996), receipt(2, 49_995), receipt(3, 49_997)),
                        Map.of(1L, issued(1, 9_997), 2L, issued(2, 49_996), 3L, issued(3, 49_998)),
                        Map.of(1L, 10_004L, 2L, 50_002L, 3L, 50_002L),
                        Map.of(
                                1L,
                                new CommitWindow(10_000_010, 10_002_500),
                                2L,
                                new CommitWindow(49_997_901, 49_999_998),
                                3L,
                                new CommitWindow(50_000_000, 50_000_123)),
                        clock,
                        clock);
        assertThat(report.gateMatches()).isTrue();
        assertThat(report.original())
                .isEqualTo(new Estimate(0, 3, new Outstanding(0, 1), new Outstanding(0, 2)));
        assertThat(report.workerMicros())
                .isEqualTo(new Estimate(2, 2, new Outstanding(1, 1), new Outstanding(1, 1)));
        assertThat(report.windowRows()).isEqualTo(3);
    }

    @Test
    void onlyTheConditionalEstimateUsesTheCommonOffset() {
        var clock = clock(2);
        var report =
                CommitBoundaryDiagnostics.report(
                        new ThroughputSegment(10, 40, 1, 1, 0L, 0L, 1L, 0, 0),
                        0,
                        List.of(receipt(1, 49_980)),
                        Map.of(1L, issued(1, 49_990)),
                        Map.of(1L, 50_000L),
                        Map.of(1L, new CommitWindow(49_998_000, 49_999_880)),
                        clock,
                        clock);
        assertThat(report.gateMatches()).isTrue();
        assertThat(report.workerMicros()).isEqualTo(report.original());
        assertThat(report.workerMicros().end()).isEqualTo(new Outstanding(0, 1));
        assertThat(report.commonOffsetSensitivity().end()).isEqualTo(new Outstanding(0, 0));
    }

    @Test
    void retainsCoarseBoundsForMissingOrReversedWindowsAndRoundsOutward() {
        var clock = clock(0);
        var report =
                CommitBoundaryDiagnostics.report(
                        new ThroughputSegment(10, 40, 3, 2, 0L, 0L, 2L, 0, 0),
                        0,
                        List.of(receipt(1, 49_900), receipt(2, 49_900), receipt(3, 50_000)),
                        Map.of(1L, issued(1, 49_990), 2L, issued(2, 49_990), 3L, issued(3, 49_990)),
                        Map.of(1L, 50_001L, 2L, 50_001L, 3L, 50_001L),
                        Map.of(
                                1L,
                                new CommitWindow(49_998_000, 49_999_999),
                                2L,
                                new CommitWindow(49_999_999, 49_999_000)),
                        clock,
                        clock);
        assertThat(report.windowRows()).isOne();
        assertThat(report.invalidWindows()).isOne();
        assertThat(report.gateMatches()).isTrue();
        assertThat(report.workerMicros()).isEqualTo(report.original());
        assertThat(report.workerMicros().end()).isEqualTo(new Outstanding(0, 2));
    }

    @Test
    void invalidWorkerOrDatabaseClockHidesCrossClockCountsButRetainsLocalAndAuditEvidence() {
        var valid = clock(0);
        var invalid = new ClockDiagnostics().report("test", 0);
        var requests = List.of(receipt(1, 100));
        var decisions = Map.of(1L, issued(1, 120));
        var committed = Map.of(1L, 125L);
        var pending = List.of(new PendingSample(110, 1, 10));
        for (var worker : List.of(valid, invalid)) {
            for (var database : List.of(valid, invalid)) {
                var segment =
                        QueuedClaimLoadCheck.throughputSegment(
                                0,
                                10,
                                0,
                                0,
                                requests,
                                decisions,
                                committed,
                                worker.bounds(),
                                database.bounds(),
                                pending);
                boolean calibrated = worker.bounds().valid() && database.bounds().valid();
                assertThat(segment)
                        .isEqualTo(
                                calibrated
                                        ? new ThroughputSegment(0, 10, 1, 1, 1L, 0L, 0L, 1, 10)
                                        : new ThroughputSegment(
                                                0, 10, 1, 1, null, null, null, 1, 10));
                assertThat(segment.meetsThroughput(1)).isEqualTo(calibrated);
                var audit =
                        CommitBoundaryDiagnostics.report(
                                segment,
                                0,
                                requests,
                                decisions,
                                committed,
                                Map.of(1L, new CommitWindow(120_000, 124_999)),
                                worker,
                                database);
                assertThat(audit.issuedRows()).isOne();
                assertThat(audit.windowRows()).isOne();
                assertThat(audit.gateMatches()).isEqualTo(calibrated ? Boolean.TRUE : null);
            }
        }
    }

    @Test
    void suppressesPartialEstimatesForInvalidCalibrationOrMissingEvidence() {
        var clock = clock(0);
        var interval = new ThroughputSegment(10, 40, 1, 1, 0L, 0L, 0L, 0, 0);
        var requests = List.of(receipt(1, 9_900));
        var decisions = Map.of(1L, issued(1, 10_000));
        var invalid =
                CommitBoundaryDiagnostics.report(
                        interval,
                        0,
                        requests,
                        decisions,
                        Map.of(1L, 10_001L),
                        Map.of(),
                        clock,
                        new ClockDiagnostics().report("test", 0));
        assertThat(invalid.clockValid()).isFalse();
        assertThat(invalid.original()).isNull();
        assertThat(invalid.commonOffsetSensitivity()).isNull();
        assertThat(invalid.gateMatches()).isNull();
        var missing =
                CommitBoundaryDiagnostics.report(
                        interval, 0, requests, decisions, Map.of(), Map.of(), clock, clock);
        assertThat(missing.missingEvidence()).isOne();
        assertThat(missing.original()).isNull();
    }
}
