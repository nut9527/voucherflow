package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.QueuedIngressDiagnostics.ResourceCoverage;
import com.example.voucherflow.QueuedIngressDiagnostics.ResourceSample;
import com.example.voucherflow.QueuedIngressDiagnostics.ResourceWindow;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

class InboxWorkerDiagnosticsTest {
    private static final String HOT = "queued-hot-api.log";
    private static final String FIRST = "queued-worker-1.log";
    private final ObjectMapper json = new ObjectMapper();

    @Test
    void includesDrainingBatchesAndSeparatesApiFromWorkers() {
        var logs = new HashMap<String, List<ResourceSample>>();
        logs.put(HOT, List.of(api(-500, 7), api(10_500, 16)));
        logs.put(
                FIRST,
                List.of(
                        worker(-1_500, 2),
                        worker(-500, 5),
                        worker(9_999, 6),
                        worker(10_001, 7),
                        worker(11_500, 13)));
        logs.put("queued-worker-2.log", List.of(worker(0, 100), worker(10_000, 103)));
        logs.put("queued-worker-3.log", List.of(worker(-2_000, 20), worker(12_000, 24)));
        logs.put("queued-store-api.log", List.of());
        var report = InboxWorkerDiagnostics.report(window(logs), 3, 0, 10);

        assertThat(report.available()).isTrue();
        assertThat(report.peers()).hasSize(4);
        var peer = report.peers().get(FIRST);
        assertThat(peer.firstMs()).isEqualTo(-500L);
        assertThat(peer.lastMs()).isEqualTo(11_500L);
        assertThat(peer.counts()).containsEntry("hint.rows", 8L).doesNotContainKey("directed");
        assertThat(report.peers().get(HOT).counts())
                .isEqualTo(Map.of("directed", 9L, "broadcast", 0L));
        assertThat(report.totals())
                .hasSize(16)
                .containsEntry("scan.empty", 15L)
                .containsEntry("directed", 9L);
    }

    @Test
    void refusesPartialTotalsForMissingPeerOrEndpointsOutsideTheTwoSecondMargin() {
        var logs = new HashMap<String, List<ResourceSample>>();
        logs.put(HOT, List.of(api(0, 0), api(12_000, 42)));
        logs.put(
                FIRST,
                List.of(worker(-1, 1), worker(2_001, 2), worker(11_999, 3), worker(14_001, 4)));
        var report = InboxWorkerDiagnostics.report(window(logs), 2, 2_000, 10);
        assertThat(report.available()).isFalse();
        assertThat(report.totals()).isEmpty();
        assertThat(report.peers().get(FIRST).unavailableReason()).isEqualTo("WINDOW_NOT_COVERED");
        assertThat(report.peers().get("queued-worker-2.log").counts()).isEmpty();
        assertThat(report.peers().get(HOT).counts()).containsEntry("directed", 42L);
    }

    @Test
    void rejectsMissingOrResetCountersEvenWhenTheEndValueHasCaughtUp() {
        for (var middle : List.of(worker(5_000, 0), api(5_000, 1))) {
            var logs =
                    Map.of(
                            HOT,
                            List.of(api(0, 0), api(10_000, 9)),
                            FIRST,
                            List.of(worker(0, 10), middle, worker(10_000, 11)));
            var report = InboxWorkerDiagnostics.report(window(logs), 1, 0, 10);
            assertThat(report.available()).isFalse();
            assertThat(report.totals()).isEmpty();
            assertThat(report.peers().get(FIRST).counts()).isEmpty();
            assertThat(report.peers().get(FIRST).unavailableReason()).contains("received");
        }
    }

    private ResourceWindow window(Map<String, List<ResourceSample>> logs) {
        var coverage = new HashMap<String, ResourceCoverage>();
        logs.forEach(
                (name, samples) ->
                        coverage.put(
                                name,
                                new ResourceCoverage(
                                        true, samples.size(), null, null, null, 0, 0)));
        return new ResourceWindow(15_000, logs, coverage);
    }

    private ResourceSample worker(long ms, long count) {
        var counters = new HashMap<String, Long>();
        for (String key :
                List.of(
                        "received",
                        "queued",
                        "dequeued",
                        "scans",
                        "scanned",
                        "hint.empty",
                        "hint.batches",
                        "hint.rows",
                        "scan.empty",
                        "scan.batches",
                        "scan.rows",
                        "misses",
                        "full",
                        "errors")) counters.put(key, count);
        counters.put("directed", count);
        return new ResourceSample(ms, ms, json.valueToTree(Map.of("inboxWorker", counters)));
    }

    private ResourceSample api(long ms, long count) {
        return new ResourceSample(
                ms,
                ms,
                json.valueToTree(
                        Map.of("inboxWorker", Map.of("directed", count, "broadcast", 0L))));
    }
}
