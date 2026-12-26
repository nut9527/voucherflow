package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.MixedCommitSnapshots.Edge;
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

    private static Sample receipt(long user, long received) {
        return new Sample(null, user, 0, 0, 0, 202, true, null, null, null, null, null, 0, 0, received);
    }
}
