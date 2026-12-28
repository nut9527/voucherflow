package com.example.voucherflow;

import static com.example.voucherflow.CommitClockEvidence.Phase.AFTER;
import static com.example.voucherflow.CommitClockEvidence.Phase.BEFORE;
import static com.example.voucherflow.CommitClockEvidence.Phase.DURING;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

class CommitClockEvidenceTest {
    @Test
    void reportsBeforeDuringAndAfterAndPreservesUncertaintyAtWindowEdges() {
        var bounds =
                CommitClockEvidence.summarize(
                        "docker-redis-time",
                        List.of(
                                new CommitClockEvidence.Sample(BEFORE, -4, -2),
                                new CommitClockEvidence.Sample(DURING, -5, -1),
                                new CommitClockEvidence.Sample(AFTER, -4, -2)));

        assertThat(bounds.valid()).isTrue();
        assertThat(bounds.sampleCount()).isEqualTo(3);
        assertThat(bounds.lowerClientOffsetMs()).isEqualTo(-5);
        assertThat(bounds.upperClientOffsetMs()).isEqualTo(-1);
        assertThat(bounds.entirelyWithin(10_004, 10_000, 50_000)).isFalse();
        assertThat(bounds.entirelyWithin(10_005, 10_000, 50_000)).isTrue();
        assertThat(bounds.entirelyWithin(49_999, 10_000, 50_000)).isTrue();
        assertThat(bounds.entirelyWithin(50_000, 10_000, 50_000)).isFalse();
    }

    @Test
    void rejectsMissingPhasesAndInconsistentClockOffsets() {
        var before = new CommitClockEvidence.Sample(BEFORE, -4, -2);
        var during = new CommitClockEvidence.Sample(DURING, -5, -1);
        var afterClockJump = new CommitClockEvidence.Sample(AFTER, 22, 23);

        assertThat(
                        CommitClockEvidence.summarize("docker-redis-time", List.of(before, during))
                                .valid())
                .isFalse();
        assertThat(
                        CommitClockEvidence.summarize(
                                        "docker-redis-time",
                                        List.of(before, during, afterClockJump))
                                .valid())
                .isFalse();
    }

    @Test
    void roundsAwayFromTheIntervalForSamplesWithSubMillisecondEndpoints() {
        var sample =
                CommitClockEvidence.Sample.of(BEFORE, 1_200_500_000L, 1_202_100_000L, 1_197_800L);
        assertThat(sample.lowerOffsetMs()).isEqualTo(2);
        assertThat(sample.upperOffsetMs()).isEqualTo(6);
    }
}
