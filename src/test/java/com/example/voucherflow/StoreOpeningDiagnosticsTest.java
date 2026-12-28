package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.ObjectMapper;

class StoreOpeningDiagnosticsTest {
    private static final CommitClockEvidence.Bounds HOST =
            new CommitClockEvidence.Bounds(true, "host", 3, 1, 1, 1, -3L, -1L);

    @Test
    void separatesClientClocksServerRejectionsAndRepeatedTimeoutCauses(@TempDir Path dir)
            throws IOException {
        var log =
                Files.writeString(
                        dir.resolve("store.log"),
                        """
                Caused by: io.lettuce.core.RedisCommandTimeoutException: private
                1970-01-01T08:00:10.001+08:00 WARN
                    at org.springframework.session.web.http.SessionRepositoryFilter$Wrapper.commitSession(unknown)
                Caused by: io.lettuce.core.RedisCommandTimeoutException: private
                Caused by: io.lettuce.core.RedisCommandTimeoutException: private
                1970-01-01T00:00:10.002Z DEBUG VF_DIRECT_CLAIM 10001 direct rejected 7 0 0 0 0 0
                1970-01-01T00:00:10.002Z DEBUG VF_DIRECT_CLAIM 10002 supplier rejected 6 0 0 0 0 0
                1970-01-01T00:00:10.002Z DEBUG VF_DIRECT_CLAIM 30002 direct rejected 9 0 0 0 0 0
                1970-01-01T00:00:10.002Z ERROR
                    at org.springframework.session.web.http.SessionRepositoryFilter.doFilterInternal(unknown)
                Caused by: io.lettuce.core.RedisCommandTimeoutException: private
                """);
        var requests =
                List.of(
                        failure("supplier", 9_999, 10_100, 429),
                        failure("read", 10_001, 11_234, 0),
                        failure("queued", 10_200, 10_300, 429),
                        failure("direct", 30_000, 30_200, 429));
        var report =
                StoreOpeningDiagnostics.report(
                        log,
                        requests,
                        10_000,
                        HOST,
                        new QueuedIngressDiagnostics.ResourceWindow(20_000, Map.of(), Map.of()));
        assertThat(report.unassignedTimeoutLines()).isOne();
        var earlier = report.bySecond().get(-1L);
        assertThat(earlier.timeoutLog())
                .isEqualTo(Map.of("causeLines", 2, "records", 1, "withSessionSaveFrame", 1));
        assertThat(earlier.failuresBySend()).containsOnlyKeys("supplier/429");
        assertThat(earlier.rejectedByPermitStart()).containsOnlyKeys("direct");
        var first = report.bySecond().get(0L);
        assertThat(first.timeoutLog()).isEqualTo(Map.of("causeLines", 1, "records", 1));
        assertThat(first.rejectedByPermitStart()).containsOnlyKeys("supplier");
        assertThat(first.failuresByResponse()).containsOnlyKeys("supplier/429");
        assertThat(first.sent()).containsOnlyKeys("read");
        assertThat(first.failuresBySend()).containsOnlyKeys("read/OTHER");
        assertThat(report.bySecond()).doesNotContainKey(20L);
        assertThat(new ObjectMapper().writeValueAsString(report)).doesNotContain("private");
    }

    @Test
    void preservesObservedIntervalsAndSkipsGapsAndResets(@TempDir Path dir) throws IOException {
        var log = Files.createFile(dir.resolve("store.log"));
        var resources =
                new QueuedIngressDiagnostics.ResourceWindow(
                        20_000,
                        Map.of(
                                "store.log",
                                List.of(
                                        point(-750, 12),
                                        point(260, 26),
                                        point(1260, 2),
                                        point(3000, 4))),
                        Map.of());
        var report = StoreOpeningDiagnostics.report(log, List.of(), 10_000, HOST, resources);
        assertThat(report.redisIntervals())
                .containsExactly(new StoreOpeningDiagnostics.Delta(-750, 260, 14, 0, 0, 7));
        assertThat(report.skippedIntervals()).isEqualTo(2);
    }

    @Test
    void invalidHostClockKeepsOnlyTheClientEvidence(@TempDir Path dir) throws IOException {
        var missing = new CommitClockEvidence.Bounds(false, "host", 0, 0, 0, 0, null, null);
        var report =
                StoreOpeningDiagnostics.report(
                        dir.resolve("absent.log"),
                        List.of(failure("redeem", 10_001, 10_002, 403)),
                        10_000,
                        missing,
                        new QueuedIngressDiagnostics.ResourceWindow(20_000, Map.of(), Map.of()));
        assertThat(report.hostClockValid()).isFalse();
        assertThat(report.redisIntervals()).isEmpty();
        assertThat(report.bySecond().get(0L).failuresByResponse()).containsEntry("redeem/403", 1);
    }

    private static QueuedClaimLoadCheck.Sample failure(
            String type, long sent, long response, int status) {
        return new QueuedClaimLoadCheck.Sample(
                new QueuedClaimLoadCheck.Event(type, 1, 0),
                1,
                sent,
                sent,
                response,
                status,
                false,
                "private",
                null,
                null,
                "private",
                null,
                0,
                1,
                1);
    }

    private static QueuedIngressDiagnostics.ResourceSample point(long offset, int completed) {
        var metrics = new ObjectMapper().createObjectNode();
        metrics.putObject("redisCommands")
                .put("completed", completed)
                .put("failed", 1)
                .put("over100Ms", 2)
                .put("peakInFlight", 7);
        return new QueuedIngressDiagnostics.ResourceSample(10_002 + offset, offset, metrics);
    }
}
