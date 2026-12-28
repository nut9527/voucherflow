package com.example.voucherflow;

import static com.example.voucherflow.CommitClockEvidence.Phase.AFTER;
import static com.example.voucherflow.CommitClockEvidence.Phase.BEFORE;
import static com.example.voucherflow.CommitClockEvidence.Phase.DURING;
import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.CommitBoundaryDiagnostics.CommitWindow;
import com.example.voucherflow.MixedCommitSnapshots.Edge;
import com.example.voucherflow.QueuedClaimLoadCheck.Decision;
import com.example.voucherflow.QueuedClaimLoadCheck.Sample;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class JointCommitEvidenceTest {
    private final List<Sample> sent = new ArrayList<>();
    private final Map<Long, Decision> decisions = new HashMap<>();
    private final Map<Long, Long> committed = new HashMap<>();
    private final Map<Long, CommitWindow> windows = new HashMap<>();

    private void issue(long user, long responseMs, long beforeUs, long afterUs) {
        String claim = "claim-" + user;
        sent.add(
                new Sample(
                        null,
                        user,
                        0,
                        0,
                        responseMs,
                        202,
                        true,
                        "OK",
                        null,
                        claim,
                        null,
                        null,
                        0,
                        0,
                        0));
        decisions.put(
                user,
                new Decision(
                        user, claim, null, null, null, 0, beforeUs / 1000, true, null, 0, null));
        committed.put(user, afterUs / 1000);
        windows.put(user, new CommitWindow(beforeUs, afterUs));
    }

    private static ClockDiagnostics.Report clock(long spreadMs) {
        var clock = new ClockDiagnostics();
        long ns = spreadMs * 1_000_000L;
        clock.redis(BEFORE, 0, ns, 0L, false);
        clock.redis(DURING, ns, ns * 2, ns / 500, false);
        clock.redis(AFTER, ns * 3, ns * 3, ns * 3 / 1000, false);
        return clock.report("test", 0);
    }

    private JointCommitEvidence.Report joint(Edge start, Edge end, long target) {
        return JointCommitEvidence.report(
                MixedCommitSnapshots.compare(start, end, true, target),
                true,
                0,
                target,
                sent,
                decisions,
                committed,
                windows,
                clock(0),
                clock(0));
    }

    @Test
    void intersectsWorkerAndDatabaseWithoutChangingEitherEstimate() {
        issue(1, 9_800, 9_901_000, 9_999_998);
        issue(2, 9_900, 10_000_000, 10_100_000);
        issue(3, 20_000, 20_010_000, 20_012_000);
        issue(4, 49_900, 49_990_000, 50_010_000);
        var start = new Edge(10, 10_000_000, 2, 0L, 1L, 1L, 2L, List.of());
        var end = new Edge(50, 50_000_000, 4, 3L, 3L, 1L, 1L, List.of());
        assertThat(MixedCommitSnapshots.compare(start, end, true, 3).verdict())
                .isEqualTo("INCONCLUSIVE");
        var result = joint(start, end, 3);
        assertThat(result.verdict()).isEqualTo("SHORTFALL");
        assertThat(result.confirmedMin()).isEqualTo(2);
        assertThat(result.confirmedMax()).isEqualTo(2);
        assertThat(result.start().doneMin()).isOne();
        assertThat(result.start().outstandingMax()).isOne();
        assertThat(joint(start, end, 2).verdict()).isEqualTo("CONFIRMED");
    }

    @Test
    void committedBeforeReceiptCountsInDoneButNeverAsOutstanding() {
        issue(1, 11_000, 9_900_000, 9_950_000);
        issue(2, 50_000, 49_000_000, 49_500_000);
        var start = new Edge(10, 10_000_000, 0, 0L, 1L, 0L, 0L, List.of());
        var end = new Edge(50, 50_000_000, 1, 1L, 2L, 0L, 0L, List.of());
        var result = joint(start, end, 1);
        assertThat(result.verdict()).isEqualTo("CONFIRMED");
        assertThat(result.start().unreceiptedMin()).isOne();
        assertThat(result.end().unreceiptedMax()).isOne();
        assertThat(result.end().doneMin()).isEqualTo(2);
        assertThat(result.end().outstandingMax()).isZero();
    }

    @Test
    void outwardRoundingAndOuterOffsetsCanLeaveTheEdgeUnresolved() {
        issue(1, 49_950, 49_998_000, 49_999_999);
        var start = new Edge(10, 10_000_000, 0, 0L, 0L, 0L, 0L, List.of());
        var end = new Edge(50, 50_000_000, 1, 0L, 1L, 0L, 1L, List.of());
        assertThat(joint(start, end, 1).verdict()).isEqualTo("INCONCLUSIVE");
        windows.put(1L, new CommitWindow(49_998_000, 49_999_000));
        assertThat(joint(start, end, 1).verdict()).isEqualTo("CONFIRMED");
        var snapshots = MixedCommitSnapshots.compare(start, end, true, 1);
        var result =
                JointCommitEvidence.report(
                        snapshots, true, 0, 1, sent, decisions, committed, windows, clock(2),
                        clock(2));
        assertThat(result.verdict()).isEqualTo("INCONCLUSIVE");
    }

    @Test
    void rejectsGrowthDespiteSufficientVolumeAndConflictingOrIncompleteEvidence() {
        issue(1, 20_000, 22_000_000, 23_000_000);
        issue(2, 40_000, 50_000_000, 51_000_000);
        var start = new Edge(10, 10_000_000, 0, 0L, 0L, 0L, 0L, List.of());
        var end = new Edge(50, 50_000_000, 2, 1L, 1L, 1L, 1L, List.of());
        assertThat(joint(start, end, 1).verdict()).isEqualTo("SHORTFALL");
        var falseDone = new Edge(50, 50_000_000, 2, 2L, 2L, 0L, 0L, List.of());
        assertThat(joint(start, falseDone, 1).verdict()).isEqualTo("CONFLICT");
        assertThat(joint(start, falseDone, 1).confirmedMin()).isNull();
        var snapshots = MixedCommitSnapshots.compare(start, end, true, 1);
        assertThat(
                        JointCommitEvidence.report(
                                        snapshots, true, 1, 1, sent, decisions, committed, windows,
                                        clock(0), clock(0))
                                .verdict())
                .isEqualTo("CONFLICT");
        assertThat(
                        JointCommitEvidence.report(
                                        snapshots, false, 0, 1, sent, decisions, committed, windows,
                                        clock(0), clock(0))
                                .verdict())
                .isEqualTo("UNAVAILABLE");
        assertThat(
                        JointCommitEvidence.report(
                                        snapshots,
                                        true,
                                        0,
                                        1,
                                        sent,
                                        decisions,
                                        committed,
                                        windows,
                                        clock(0),
                                        new ClockDiagnostics().report("test", 0))
                                .verdict())
                .isEqualTo("UNAVAILABLE");
        windows.put(1L, new CommitWindow(23_000_000, 22_000_000));
        assertThat(joint(start, end, 1).verdict()).isEqualTo("CONFLICT");
        windows.remove(1L);
        assertThat(joint(start, end, 1).verdict()).isEqualTo("UNAVAILABLE");
    }
}
