package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import vfload.LeaseTiming.Sample;

class ConnectionAttributionTest {
    @TempDir Path directory;

    @Test
    void oneLeaseCanCoverTwoSecondsAndOneTransactionCanDecideSeveralClaims() throws Exception {
        long start = 1_800_000_000_000L;
        Path log = directory.resolve("worker.log");
        String marker = "VF_TX_US 1 45 4 50 1 0 TX_ID 7 -- VF_CLAIM_COMMITTED 1 ";
        Files.writeString(
                log,
                "VF_LEASE queuedWorker "
                        + (start + 990)
                        + " 1000000 30000000\n"
                        + marker
                        + "8 "
                        + (start + 1020)
                        + "\n"
                        + marker
                        + "9 "
                        + (start + 1020));
        var report =
                ConnectionAttribution.report(
                        List.of(new Sample("redeem", start + 50, 0, 4_000_000)),
                        List.of(log),
                        start,
                        start + 2000);
        assertThat(report.get("heldMsBySecond"))
                .isEqualTo(
                        Map.of(
                                0L,
                                Map.of("redeem", 4.0, "queuedWorker", 10.0),
                                1L,
                                Map.of("queuedWorker", 20.0)));
        var timeline =
                QueuedWorkerDiagnostics.timeline(
                        List.of(log), 1, start, List.of(), Map.of(), Set.of(8L, 9L), 3);
        assertThat(timeline.get(1))
                .containsEntry("newDecisionsCommitted", 2)
                .containsEntry("committedTransactionsByBatchSize", Map.of(2, 1));
    }
}
