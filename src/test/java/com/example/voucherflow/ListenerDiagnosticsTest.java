package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.ObjectMapper;

class ListenerDiagnosticsTest {
    @TempDir Path directory;

    @Test
    void alignsKernelAndConnectSeparatelyAndDoesNotTurnMissingCountersIntoZero() throws Exception {
        var log = directory.resolve("probe.log");
        Files.writeString(
                log,
                """
                VF_HOT_LISTENER 900 {"kernelEpochMs":898,"connectMs":1.3,"sampleCostMs":3,"ListenOverflows":9}
                VF_HOT_LISTENER 1101 {"kernelEpochMs":1097,"connectMs":5,"failure":"REFUSED","listenRxQueue":8,"ListenOverflows":10,"sampleCostMs":9,"private":1}
                VF_HOT_LISTENER 1601 {"kernelEpochMs":1597,"connectMs":2,"sampleCostMs":5,"ListenOverflows":1}
                VF_HOT_LISTENER 1701 {bad
                VF_HOT_LISTENER 2301 {"kernelEpochMs":2299,"connectMs":1,"sampleCostMs":3}
                """);
        var clock = new CommitClockEvidence.Bounds(true, "test", 3, 1, 1, 1, 1L, 3L);
        var report = ListenerDiagnostics.report(log, 1_000, 2_000, clock, new ObjectMapper());
        assertThat(report.samples()).hasSize(3);
        assertThat(report.malformed()).isOne();
        assertThat(report.counterResets()).isOne();
        var point = report.samples().get(1);
        assertThat(point.relativeMs()).isEqualTo(103L);
        assertThat(point.kernelRelativeMs()).isEqualTo(99L);
        assertThat(point.counters()).isEqualTo(Map.of("ListenOverflows", 10L));
        assertThat(point.listenRxQueue()).isEqualTo(8L);
        assertThat(point.failure()).isEqualTo("REFUSED");
        assertThat(report.samples().getFirst().listenRxQueue()).isNull();
    }

    @Test
    void unusableClockRetainsLocalObservationsWithoutClaimingAlignment() throws Exception {
        var log = directory.resolve("unaligned.log");
        Files.writeString(
                log,
                """
                VF_HOT_LISTENER 1101 {"kernelEpochMs":1097,"connectMs":5,"failure":"private detail","sampleCostMs":9}
                """);
        var clock = new CommitClockEvidence.Bounds(false, "test", 0, 0, 0, 0, null, null);
        var report = ListenerDiagnostics.report(log, 1_000, 2_000, clock, new ObjectMapper());
        assertThat(report.clockValid()).isFalse();
        var p = report.samples().getFirst();
        assertThat(p.kernelRelativeMs()).isNull();
        assertThat(p.relativeMs()).isNull();
        assertThat(p.failure()).isEqualTo("UNCLASSIFIED");
    }

    @Test
    void workerCommitWindowBelongsOnlyToUsersLoggedForThatBatchAndCampaign() throws Exception {
        var log = directory.resolve("worker.log");
        String line =
                "VF_TX_US 1 45 4 50 1 0 TX_ID 7 VF_COMMIT_US 1800000000000123 1800000000000456";
        Files.writeString(
                log,
                line
                        + " -- VF_CLAIM_COMMITTED 1 8 1800000000001\n"
                        + line
                        + " -- VF_CLAIM_COMMITTED 2 9 1800000000001\n");
        var windows = new HashMap<Long, CommitBoundaryDiagnostics.CommitWindow>();
        QueuedWorkerDiagnostics.timeline(
                List.of(log), 1, 1_800_000_000_000L, List.of(), Map.of(), Set.of(8L), 3, windows);
        assertThat(windows).containsOnlyKeys(8L);
        assertThat(windows.get(8L))
                .isEqualTo(
                        new CommitBoundaryDiagnostics.CommitWindow(
                                1_800_000_000_000_123L, 1_800_000_000_000_456L));
    }
}
