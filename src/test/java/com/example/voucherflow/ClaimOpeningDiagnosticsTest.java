package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.ClaimDeliveryEvidence.Arrival;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ClaimOpeningDiagnosticsTest {
    private static final long START = 100_000;

    @Test
    void keepsLateSendsInTheirPlannedCohortButCountsActualTrafficSeparately() {
        var rows =
                ClaimOpeningDiagnostics.summarize(
                        List.of(
                                success(START + 999, 200_000_001L),
                                success(START, 200_000_000L),
                                success(START + 1_000, 10_000_000L)),
                        START,
                        2,
                        Map.of(0L, 1L, 1L, 2L));

        assertThat(rows).hasSize(2);
        var first = rows.getFirst();
        assertThat(first.planned()).isEqualTo(2);
        assertThat(first.sent()).isEqualTo(2);
        assertThat(first.sentInSecond()).isOne();
        assertThat(first.receiptsOver200Ms()).isOne();
        assertThat(first.planToReceipt().p95Ms()).isEqualTo(201);
        assertThat(first.planToReceipt().p99Ms()).isEqualTo(201);
        assertThat(first.actualSendToReceipt().p95Ms()).isEqualTo(199);
        assertThat(first.dispatchDelay().p95Ms()).isEqualTo(2);
        assertThat(first.detailsVerified()).isEqualTo(2);
        assertThat(first.eligibleWithinTwoSeconds()).isEqualTo(2);
        assertThat(first.planToDetail().p95Ms()).isEqualTo(400);
        assertThat(rows.getLast().planned()).isOne();
        assertThat(rows.getLast().sentInSecond()).isEqualTo(2);
    }

    @Test
    void retainsFailuresAndEmptySecondsAndExcludesTheRestOfTheRound() {
        var missed =
                new Arrival(
                        1,
                        null,
                        START,
                        null,
                        null,
                        0,
                        "NOT_SENT",
                        false,
                        null,
                        null,
                        false,
                        null,
                        null,
                        0,
                        null,
                        null,
                        null,
                        "DETAIL_NOT_OBSERVED",
                        null,
                        null,
                        null,
                        null);
        var rejected =
                new Arrival(
                        2,
                        null,
                        START,
                        START + 1,
                        START + 300,
                        429,
                        "429_RATE_LIMITED",
                        false,
                        null,
                        null,
                        false,
                        null,
                        null,
                        0,
                        1_000_000L,
                        null,
                        null,
                        "DETAIL_NOT_OBSERVED",
                        null,
                        null,
                        null,
                        null);
        var rows =
                ClaimOpeningDiagnostics.summarize(
                        List.of(
                                missed,
                                rejected,
                                success(START - 3, 10_000_000L),
                                success(START + 10_000, 10_000_000L)),
                        START,
                        60,
                        Map.of(0L, 1L, 10L, 1L));

        assertThat(rows).hasSize(10);
        var first = rows.getFirst();
        assertThat(first.planned()).isEqualTo(2);
        assertThat(first.sent()).isOne();
        assertThat(first.accepted()).isZero();
        assertThat(first.receiptsOver200Ms()).isZero();
        assertThat(first.planToReceipt().p95Ms()).isNull();
        assertThat(first.dispatchDelay().samples()).isOne();
        assertThat(first.failureCounts())
                .containsEntry("NOT_SENT", 1)
                .containsEntry("429_RATE_LIMITED", 1);
        assertThat(rows.getLast().second()).isEqualTo(9);
        assertThat(rows.getLast().sentInSecond()).isZero();
        assertThat(rows.getLast().dispatchDelay().p95Ms()).isNull();
    }

    private static Arrival success(long planned, long receiptNanos) {
        return new Arrival(
                3,
                "claim",
                planned,
                planned + 2,
                planned + receiptNanos / 1_000_000,
                202,
                "202_OK",
                true,
                "order",
                "voucher",
                true,
                planned + 300,
                planned + 400,
                1,
                2_000_000L,
                planned + 290,
                planned + 400,
                "DETAIL_VERIFIED",
                receiptNanos,
                400_000_000L,
                400_000_000L,
                planned + 295);
    }
}
