package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class ClaimDeliveryEvidenceTest {
    private static final long START = 100_000;

    @Test
    void includesLateCommitsInTheirArrivalCohortAndUsesAnInclusiveThreeSecondDeadline() {
        var atDeadline = issued(START + 9_996, START + 9_998, START + 12_998, START + 13_090);
        var pastDeadline = issued(START + 9_997, START + 9_999, START + 13_000, START + 13_250);
        var nextCohort = issued(START + 10_000, START + 10_000, START + 10_002, START + 10_010);
        var arrivals = List.of(atDeadline, pastDeadline, nextCohort);

        var first = ClaimDeliveryEvidence.summarize(arrivals, START, 0, 10);
        assertThat(first.planned()).isEqualTo(2);
        assertThat(first.committed()).isEqualTo(2);
        assertThat(first.issuedWithin3s()).isOne();
        assertThat(first.actualSendToCommit())
                .isEqualTo(new ClaimDeliveryEvidence.Latencies(2, 3000L, 3001L, 3001L, 3001L));
        assertThat(first.planToCommit().p95Ms()).isEqualTo(3003);
        assertThat(first.actualSendToVisible().p95Ms()).isEqualTo(3251);

        var second = ClaimDeliveryEvidence.summarize(arrivals, START, 10, 10);
        assertThat(second.planned()).isOne();
        assertThat(second.issuedWithin3s()).isOne();
        assertThat(second.actualSendToCommit().p95Ms()).isEqualTo(2);
    }

    @Test
    void separatesOpenArrivalsFromMeasuredSamplesEvenWhenTheMeasuredP95LooksGood() {
        var arrivals =
                List.of(
                        issued(START, START, START + 10, START + 20),
                        arrival(START, null, 0, false, false, null, null),
                        arrival(START, START, 429, false, false, null, null),
                        arrival(START, START, 202, true, true, null, START + 21),
                        arrival(START, START, 202, true, false, START + 12, START + 22),
                        arrival(START, START, 202, true, true, START - 1, START + 23));

        var cohort = ClaimDeliveryEvidence.summarize(arrivals, START, 0, 10);
        assertThat(cohort.planned()).isEqualTo(6);
        assertThat(cohort.sent()).isEqualTo(5);
        assertThat(cohort.accepted()).isEqualTo(4);
        assertThat(cohort.issuedWithin3s()).isOne();
        assertThat(cohort.missingCommit()).isEqualTo(5);
        assertThat(cohort.missingVisible()).isEqualTo(4);
        assertThat(cohort.invalidTimeline()).isOne();
        assertThat(cohort.actualSendToCommit().samples()).isOne();
        assertThat(cohort.actualSendToCommit().p95Ms()).isEqualTo(10);
        assertThat(cohort.actualSendToVisible().samples()).isEqualTo(2);
    }

    @Test
    void toleratesWallClockRoundingOnlyWithAValidMonotonicDispatch() {
        var rounded = issued(START, START - 2, START + 10, START + 20);
        var shifted = issued(START, START - 3, START + 10, START + 20);
        var early =
                new ClaimDeliveryEvidence.Arrival(
                        1,
                        "claim",
                        START,
                        START,
                        null,
                        202,
                        "OK",
                        true,
                        "order",
                        "voucher",
                        true,
                        START + 10,
                        START + 20,
                        1,
                        -1L,
                        START + 9,
                        null,
                        "DETAIL_NOT_OBSERVED",
                        1L,
                        20_000_000L,
                        null,
                        START + 10);
        var cohort =
                ClaimDeliveryEvidence.summarize(List.of(rounded, shifted, early), START, 0, 10);
        assertThat(cohort.invalidTimeline()).isEqualTo(2);
        assertThat(cohort.committed()).isOne();
        assertThat(cohort.actualSendToCommit().p95Ms()).isEqualTo(12);
        assertThat(cohort.planToCommit().p95Ms()).isEqualTo(10);
    }

    @Test
    void leavesEligibilityUnknownButKeepsClientMeasurementsWhenCalibrationFails() {
        var rows = List.of(detail(1_900_000_000L, "DETAIL_VERIFIED"));
        var cohort = ClaimDeliveryEvidence.summarize(rows, START, 0, 10, false);
        assertThat(cohort.eligibleWithinTwoSeconds()).isNull();
        assertThat(cohort.withinTwoSeconds()).isFalse();
        assertThat(cohort.planToDetail().p95Ms()).isEqualTo(1900);
        assertThat(cohort.failureCounts()).containsEntry("CLOCK_UNAVAILABLE", 1);
        var opening = ClaimOpeningDiagnostics.summarize(rows, START, 10, java.util.Map.of(), false);
        assertThat(opening).allMatch(s -> s.eligibleWithinTwoSeconds() == null);
    }

    @Test
    void usesMonotonicTwoSecondDeadlineAndEveryPlannedArrival() {
        var onTime = detail(2_000_000_000L, "DETAIL_VERIFIED");
        var after = detail(2_001_000_000L, "DETAIL_VERIFIED");
        var mismatch = detail(1_500_000_000L, "DETAIL_MISMATCH");
        var cohort =
                ClaimDeliveryEvidence.summarize(List.of(onTime, after, mismatch), START, 0, 10);
        assertThat(cohort.eligibleWithinTwoSeconds()).isOne();
        assertThat(cohort.detailsVerified()).isEqualTo(2);
        assertThat(cohort.detailsMismatched()).isOne();
        assertThat(cohort.planToDetail().p95Ms()).isEqualTo(2_001);
        assertThat(cohort.actualSendToDetail().p95Ms()).isEqualTo(2_000);
        assertThat(cohort.failureCounts())
                .containsEntry("DETAIL_AFTER_DEADLINE", 1)
                .containsEntry("DETAIL_MISMATCH", 1);
    }

    @Test
    void acceptsExactly5700TimelyDetailsOutOf6000() {
        assertThat(summarizeWithOnTimeCount(5_700).withinTwoSeconds()).isTrue();
        assertThat(summarizeWithOnTimeCount(5_699).withinTwoSeconds()).isFalse();
    }

    @Test
    void rejectsImpossibleCommitOrderAndDistinguishesAValidUncertaintyInterval() {
        var beforeVisible = detail(1_500_000_000L, "DETAIL_VERIFIED");
        var impossible =
                new ClaimDeliveryEvidence.Arrival(
                        2,
                        "claim",
                        START,
                        START,
                        START + 2,
                        202,
                        "OK",
                        true,
                        "order",
                        "voucher",
                        true,
                        START + 1_200,
                        START + 1_000,
                        1,
                        0L,
                        START + 1_100,
                        START + 1_500,
                        "DETAIL_VERIFIED",
                        2_000_000L,
                        1_000_000_000L,
                        1_500_000_000L,
                        START + 1_190);
        var cohort =
                ClaimDeliveryEvidence.summarize(List.of(beforeVisible, impossible), START, 0, 10);
        assertThat(cohort.invalidTimeline()).isOne();
        assertThat(cohort.eligibleWithinTwoSeconds()).isOne();
    }

    private static ClaimDeliveryEvidence.Cohort summarizeWithOnTimeCount(int count) {
        var arrivals =
                IntStream.range(0, 6_000)
                        .mapToObj(
                                i ->
                                        detail(
                                                i < count ? 2_000_000_000L : 2_001_000_000L,
                                                "DETAIL_VERIFIED"))
                        .toList();
        return ClaimDeliveryEvidence.summarize(arrivals, START, 0, 10);
    }

    private static ClaimDeliveryEvidence.Arrival detail(long detailFromPlanNanos, String outcome) {
        return new ClaimDeliveryEvidence.Arrival(
                1,
                "claim",
                START,
                START + 1,
                START + 2,
                202,
                "OK",
                true,
                "order",
                "voucher",
                true,
                START + 1_001,
                START + 1_000,
                1,
                1_000_000L,
                START + 990,
                START + detailFromPlanNanos / 1_000_000,
                outcome,
                2_000_000L,
                1_000_000_000L,
                detailFromPlanNanos,
                START + 999);
    }

    private static ClaimDeliveryEvidence.Arrival issued(
            long planned, long sent, long commit, long visible) {
        return arrival(planned, sent, 202, true, true, commit, visible);
    }

    private static ClaimDeliveryEvidence.Arrival arrival(
            long planned,
            Long sent,
            int status,
            boolean accepted,
            boolean matches,
            Long commit,
            Long visible) {
        return new ClaimDeliveryEvidence.Arrival(
                1,
                "claim",
                planned,
                sent,
                null,
                status,
                "outcome",
                accepted,
                "order",
                "voucher",
                matches,
                commit,
                visible,
                1,
                sent == null ? null : Math.max(0, sent - planned) * 1_000_000,
                commit,
                null,
                "DETAIL_NOT_OBSERVED",
                sent == null ? null : Math.max(0, sent - planned) * 1_000_000,
                visible == null ? null : (visible - planned) * 1_000_000,
                null,
                commit);
    }
}
