package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class QueuedIngressDiagnosticsTest {
    @Test
    void joinsTracesByCampaignAndUserAndSkipsStagesThatWereNeverReached() {
        var ok = new QueuedClaimLoadCheck.Sample(null, 8, 100, 101, 133, 202, true, "202_OK", null, null, null, null, 1, 1, 3);
        var no = new QueuedClaimLoadCheck.Sample(null, 9, 100, 101, 140, 429, false, "429", null, null, null, null, 1, 2, 4);
        var log = List.of(
                "VF_CLAIM_ROUTE 3 8 202 [102, 103, 104, 110, 111, 112, 117, 123, 127, 131]",
                "VF_CLAIM_ROUTE 4 8 202 [102, 103, 104, 110, 111, 112, 117, 123, 127, 131]",
                "VF_CLAIM_ROUTE 3 9 429 [105, 110, 111, 119, 120, 121, 129, 0, 0, 135]");
        var clock = new CommitClockEvidence.Bounds(true, "fixture", 3, 1, 1, 1, -5L, 7L);
        var report = QueuedIngressDiagnostics.report(log, 3, List.of(ok, no), clock);
        var accepted = (Map<?, ?>) report.get("accepted");
        var rejected = (Map<?, ?>) report.get("notAccepted");
        assertThat(accepted.get("matchedTraces")).isEqualTo(1);
        assertThat(rejected.get("matchedTraces")).isEqualTo(1);
        assertThat(((Map<?, ?>) accepted.get("stageTimingsMs")).get("brokerAck"))
                .isEqualTo(Map.of("count", 1, "p95Ms", 6L, "p99Ms", 6L));
        var stages = (Map<?, ?>) accepted.get("stageTimingsMs");
        assertThat(stages.get("clientSendToServletFilterUpperBound"))
                .isEqualTo(Map.of("count", 1, "p95Ms", 9L, "p99Ms", 9L));
        assertThat(stages.get("servletCompletionToClientReceiptUpperBound"))
                .isEqualTo(Map.of("count", 1, "p95Ms", 7L, "p99Ms", 7L));
        assertThat(((Map<?, ?>) report.get("slowestFivePercentAccepted")).get("matchedTraces")).isEqualTo(1);
        var rejectedStages = (Map<?, ?>) rejected.get("stageTimingsMs");
        assertThat(rejectedStages.get("reserve")).isEqualTo(Map.of("count", 1, "p95Ms", 8L, "p99Ms", 8L));
        assertThat(rejectedStages.get("brokerAck")).isNull();
        assertThat(report.get("duplicateTraces")).isEqualTo(0);
    }
}
