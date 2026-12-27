package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.MixedCommitSnapshots.Edge;
import com.example.voucherflow.MixedCommitSnapshots.Range;
import com.example.voucherflow.MixedCommitSnapshots.Read;
import com.example.voucherflow.QueuedClaimLoadCheck.ClientClock;
import com.example.voucherflow.QueuedClaimLoadCheck.Sample;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class MixedCommitSnapshotsTest {
    @Test
    void bracketsOnlyReceiptedUsersAndIgnoresStraddlingReads() {
        var samples = List.of(receipt(1, 10), receipt(2, 20), receipt(3, 95), receipt(4, 100));
        var edge = MixedCommitSnapshots.edge(10, 100, new ClientClock(0, 0), samples, List.of(
                new Read(60, 62, 1, 1L, null),
                new Read(90, 92, 2, null, Set.of(2L, 4L)),
                new Read(98, 101, 3, 1000L, null),
                new Read(99, 102, 4, null, Set.of()),
                new Read(102, 105, 5, null, Set.of(2L, 4L)),
                new Read(109, 112, 6, 2L, null)));
        assertThat(edge.received()).isEqualTo(3);
        assertThat(edge.doneMin()).isEqualTo(1);
        assertThat(edge.doneMax()).isEqualTo(2);
        assertThat(edge.outstandingMin()).isEqualTo(1);
        assertThat(edge.outstandingMax()).isEqualTo(2);
    }

    @Test
    void requiresEvidenceOnBothSidesAndAnIndependentAudit() {
        var first = new Edge(10, 0, 60, 53L, 56L, 4L, 7L, List.of());
        var last = new Edge(50, 0, 300, 296L, 298L, 2L, 4L, List.of());
        var missing = MixedCommitSnapshots.edge(10, 100, new ClientClock(0, 0), List.of(), List.of());
        assertThat(MixedCommitSnapshots.compare(missing, last, true, 240).verdict()).isEqualTo("UNBOUNDED");
        assertThat(MixedCommitSnapshots.compare(first, last, false, 240).verdict()).isEqualTo("HOT_AUDIT_INCOMPLETE");
        assertThat(MixedCommitSnapshots.compare(first, last, true, 240).verdict()).isEqualTo("CONFIRMED");
        assertThat(MixedCommitSnapshots.compare(first, last, true, 241).verdict()).isEqualTo("INCONCLUSIVE");
        assertThat(MixedCommitSnapshots.compare(first, last, true, 246).verdict()).isEqualTo("SHORTFALL");
        var growth = new Edge(50, 0, 310, 299L, 301L, 9L, 11L, List.of());
        assertThat(MixedCommitSnapshots.compare(first, growth, true, 240).verdict()).isEqualTo("SHORTFALL");
    }

    @Test
    void narrowsOnlyAuditedBoundsUsingActualDispatchAndTheScannedUsers() {
        var sent = List.of(receipt(1, 10), receipt(2, 20), receipt(3, 99), receipt(4, 110),
                receipt(5, 105), sample(6, 100, 111), sample(7, 98, 119));
        var range = new Range(2, 5);
        var reads = List.of(
                new Read(60, 62, 1, 1L, null),
                new Read(90, 92, 2, null, Set.of(2L, 5L), range, Set.of(3L, 4L)),
                new Read(98, 100, 3, null, Set.of(), range, Set.of(2L, 5L)),
                new Read(100, 105, 4, null, Set.of(2L), range, Set.of(3L, 4L, 5L)),
                new Read(120, 125, 5, 6L, null));
        var clock = new ClientClock(0, 0);
        var raw = MixedCommitSnapshots.edge(10, 100, clock, sent, reads, false);
        assertThat(raw.orderEvidence()).isNull();
        assertThat(raw.doneMin()).isEqualTo(1);
        assertThat(raw.doneMax()).isEqualTo(6);
        assertThat(raw.outstandingMax()).isEqualTo(2);
        var edge = MixedCommitSnapshots.edge(10, 100, clock, sent, reads, true);
        // 第 4 笔未收回执也能由订单证明提交。第 6 笔在边界才发出，第 7 笔不在探测范围内。
        assertThat(edge.orderEvidence().consistent()).isTrue();
        assertThat(edge.orderEvidence().originalDoneMin()).isEqualTo(raw.doneMin());
        assertThat(edge.orderEvidence().originalDoneMax()).isEqualTo(raw.doneMax());
        assertThat(edge.doneMin()).isEqualTo(3);
        assertThat(edge.doneMax()).isEqualTo(5);
        assertThat(edge.outstandingMin()).isEqualTo(1);
        assertThat(edge.outstandingMax()).isEqualTo(1);
        assertThat(edge.reads().get(1).orders()).isEqualTo(2);
        assertThat(MixedCommitSnapshots.edge(10, 100, clock, sent, reads.subList(0, 4), true).bounded()).isFalse();
    }

    @Test
    void rejectsReversedOrderVisibilityUnknownUsersAndDuplicateDispatch() {
        var sent = List.of(receipt(1, 10), receipt(2, 110));
        var range = new Range(1, 2);
        var clock = new ClientClock(0, 0);
        var last = new Edge(50, 0, 2, 2L, 2L, 0L, 0L, List.of());
        for (var after : List.of(
                new Read(101, 104, 3, null, Set.of(2L), range, Set.of(1L)),
                new Read(101, 104, 3, null, Set.of(9L), range, Set.of(1L, 2L)),
                new Read(101, 104, 3, null, Set.of(2L), range, Set.of(1L, 2L)))) {
            var reads = List.of(new Read(60, 62, 1, 1L, null),
                    new Read(90, 92, 2, null, Set.of(), range, Set.of(1L, 2L)),
                    after, new Read(120, 125, 4, 2L, null));
            var edge = MixedCommitSnapshots.edge(10, 100, clock, sent, reads, true);
            assertThat(edge.bounded()).isFalse();
            assertThat(MixedCommitSnapshots.compare(edge, last, true, 1).verdict()).isEqualTo("CONFLICT");
        }
        var reads = List.of(new Read(60, 62, 1, 1L, null),
                new Read(90, 92, 2, null, Set.of(), range, Set.of(1L)),
                new Read(101, 104, 3, null, Set.of(), range, Set.of(1L)),
                new Read(120, 125, 4, 2L, null));
        var duplicate = List.of(receipt(1, 10), receipt(1, 110));
        assertThat(MixedCommitSnapshots.edge(10, 100, clock, duplicate, reads, true).bounded()).isFalse();
    }

    @Test
    void rejectsConflictingReadsEvenOnTheSameSideOfTheEdge() {
        var sent = List.of(receipt(1, 10), receipt(2, 110));
        var range = new Range(1, 2);
        for (var disputed : List.of(
                new Read(90, 92, 3, null, Set.of(), range, Set.of(1L)),
                new Read(90, 92, 3, null, Set.of(), new Range(1, 1), Set.of(1L, 2L)),
                new Read(90, 92, 3, null, Set.of(), new Range(1, 3), Set.of(1L, 2L, 3L)))) {
            var reads = List.of(new Read(60, 62, 1, 1L, null),
                    new Read(70, 72, 2, null, Set.of(), range, Set.of(1L, 2L)),
                    disputed, new Read(101, 104, 4, null, Set.of(), range, Set.of(1L, 2L)),
                    new Read(120, 125, 5, 2L, null));
            var edge = MixedCommitSnapshots.edge(10, 100, new ClientClock(0, 0), sent, reads, true);
            assertThat(edge.orderEvidence().consistent()).isFalse();
            assertThat(edge.bounded()).isFalse();
        }
    }

    private static Sample receipt(long user, long received) {
        return sample(user, 1, received);
    }

    private static Sample sample(long user, long sent, long received) {
        return new Sample(null, user, 0, 0, 0, 202, true, null, null, null, null, null, 0, sent, received);
    }
}
