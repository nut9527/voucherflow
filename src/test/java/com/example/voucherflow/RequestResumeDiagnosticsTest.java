package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.QueuedIngressDiagnostics.ResourceSample;
import java.util.List;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

class RequestResumeDiagnosticsTest {
    private static final CommitClockEvidence.Bounds CLOCK =
            new CommitClockEvidence.Bounds(true, "test", 3, 1, 1, 1, 1L, 1L);
    private static final List<ResourceSample> RESOURCES =
            List.of(
                    new ResourceSample(
                            9900,
                            -100,
                            new ObjectMapper()
                                    .valueToTree(
                                            java.util.Map.of(
                                                    "monotonicNanos",
                                                    -100_000_000L,
                                                    "gcMs",
                                                    10,
                                                    "jitMs",
                                                    5))),
                    new ResourceSample(
                            10900,
                            900,
                            new ObjectMapper()
                                    .valueToTree(
                                            java.util.Map.of(
                                                    "monotonicNanos",
                                                    900_000_000L,
                                                    "gcMs",
                                                    18,
                                                    "jitMs",
                                                    20,
                                                    "httpActive",
                                                    22,
                                                    "inboxDepth",
                                                    4))));

    @Test
    void groupsByNotificationAndSubmissionTimeEvenWhenLogsArriveOutOfOrder() {
        var report =
                run(
                        List.of(
                                "x VF_REDIS_RESUME 30000000000 2000000 1000000",
                                "VF_DISPATCH 11000 1000000000 5000000 0 -1 300 1",
                                "VF_DISPATCH 10020 20000000 2000 20000100 250000000 210 0",
                                "VF_REDIS_RESUME 9999999999 300000000 1500000",
                                "VF_INBOX_SIGNAL MATCHED 9999999999 10000000 30000000 42000000",
                                "VF_INBOX_SIGNAL RETRIED 10000000000 70000000 5000000 1000000",
                                "VF_INBOX_SIGNAL READY 100 0 0 0",
                                "VF_REDIS_RESUME -1 500 1000",
                                "VF_INBOX_SIGNAL MATCHED 60000000000 100 100 100"));
        assertThat(report.alignment()).isEqualTo("HOT_MONOTONIC");
        assertThat(report.maxClockDifferenceMs()).isZero();
        assertThat(report.opening().missed()).isOne();
        assertThat(report.opening().platformLate().samples()).isEqualTo(2);
        assertThat(report.opening().virtualStart().p95Ms()).isEqualTo(250);
        assertThat(report.opening().redisResume().p95Ms()).isEqualTo(300);
        assertThat(report.steady().redisResume().p95Ms()).isEqualTo(2);
        assertThat(report.opening().sqlResume().p95Ms()).isEqualTo(42);
        assertThat(report.opening().sqlOutcomes()).containsEntry("READY", 1);
        assertThat(report.bySecond().get(9L).sqlLongest()).containsEntry("resume", 1);
        assertThat(report.window().sqlQueue().samples()).isEqualTo(2);
        assertThat(report.window().sqlTransaction().p95Ms()).isEqualTo(30);
        assertThat(report.resources())
                .containsExactly(
                        new RequestResumeDiagnostics.Resource(900, 1000L, 22L, 4L, 8L, 15L));
    }

    @Test
    void excludesFailuresAndMalformedSamplesFromMatchedTimings() {
        var result =
                run(
                        List.of(
                                "VF_INBOX_SIGNAL WITHDRAWN 10 0 0 0",
                                "VF_INBOX_SIGNAL TIMEOUT 11 0 0 0",
                                "VF_INBOX_SIGNAL FAILED 12 0 0 0",
                                "VF_INBOX_SIGNAL UNPAIRED 13 0 0 0",
                                "VF_INBOX_SIGNAL QUEUE_FULL 14 0 0 0",
                                "VF_INBOX_SIGNAL FAILED 15 0 1 0",
                                "VF_INBOX_SIGNAL MATCHED 1 -1 0 0",
                                "VF_DISPATCH 10000 0 0 0 -1 200 0",
                                "VF_REDIS_RESUME 12345678901234567890 1 2"));
        assertThat(result.malformed()).isEqualTo(4);
        assertThat(result.window().sqlOutcomes()).hasSize(5);
        assertThat(result.window().sqlResume().samples()).isZero();
        assertThat(result.window().redisCommand().samples()).isZero();
        assertThat(result.window().virtualStart().samples()).isZero();
    }

    @Test
    void refusesToAlignWithoutAClockOrAnAnchor() {
        var invalid = new CommitClockEvidence.Bounds(false, "test", 0, 0, 0, 0, null, null);
        assertThat(
                        RequestResumeDiagnostics.report(List.of(), RESOURCES, 0, 10, invalid)
                                .alignment())
                .isEqualTo("INVALID_CLOCK");
        assertThat(RequestResumeDiagnostics.report(List.of(), List.of(), 0, 10, CLOCK).alignment())
                .isEqualTo("NO_ANCHOR");
    }

    private RequestResumeDiagnostics.Report run(List<String> lines) {
        return RequestResumeDiagnostics.report(lines, RESOURCES, 10001, 70001, CLOCK);
    }
}
