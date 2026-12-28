package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.ClaimDeliveryEvidence.Arrival;
import com.example.voucherflow.QueuedClaimLoadCheck.Event;
import com.example.voucherflow.QueuedClaimLoadCheck.Sample;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class InboxOpeningReportTest {
    private static final long START = 100_000L;
    private static final long ROUND_NANOS = 800_000L;

    @Test
    void groupsPlannedRequestsAcrossTheWindowAndCountsActualSendsSeparately() {
        var arrivals =
                List.of(
                        success(999, 2_000_000_000L),
                        success(59_999, 2_000_000_001L),
                        success(-1, 900_000_000L),
                        success(60_000, 900_000_000L));
        var samples =
                List.of(
                        sample("redeem", 999, true),
                        sample("redeem", 900, false),
                        sample("redeem", -1, true),
                        sample("redeem", 60_000, true),
                        sample("direct", 999, true));
        var rows =
                InboxOpeningReport.summarize(
                        arrivals, samples, ROUND_NANOS, START, 60, Map.of(1L, 1L, 60L, 1L), true);
        assertThat(rows).hasSize(60);
        assertThat(rows.getFirst())
                .isEqualTo(
                        new InboxOpeningReport.Second(0, 1, 1, 0, 1, 201L, 0, 0, 1, 1, 2, 1, 91L));
        assertThat(rows.get(1))
                .isEqualTo(
                        new InboxOpeningReport.Second(1, 0, 0, 1, 0, null, 0, 0, 0, 0, 0, 0, null));
        assertThat(rows.getLast())
                .isEqualTo(
                        new InboxOpeningReport.Second(
                                59, 1, 1, 0, 1, 201L, 0, 0, 0, 0, 0, 0, null));
    }

    @Test
    void separatesThrottleAndConnectionFailuresAndKeepsClientEvidenceWithoutCalibration() {
        var arrivals =
                List.of(
                        success(0, 1_500_000_000L),
                        failure(429, "429_RATE_LIMITED"),
                        failure(0, "ConnectException"),
                        failure(0, "ConnectException/ConnectException/UNCLASSIFIED"),
                        failure(0, "HttpConnectTimeoutException/TIMEOUT"),
                        failure(0, "HttpTimeoutException/TIMEOUT"),
                        failure(0, "NOT_SENT"));
        var rows =
                InboxOpeningReport.summarize(
                        arrivals, List.of(), ROUND_NANOS, START, 1, Map.of(0L, 6L), false);
        assertThat(rows.getFirst())
                .isEqualTo(
                        new InboxOpeningReport.Second(
                                0, 7, 6, 6, 1, 201L, 1, 3, 1, null, 0, 0, null));
    }

    private static Arrival success(long offsetMs, long detailNs) {
        long t = START + offsetMs;
        return new Arrival(
                1,
                "claim",
                t,
                t + 2,
                t + 201,
                202,
                "202_OK",
                true,
                "order",
                "voucher",
                true,
                t + 300,
                t + 400,
                1,
                2_000_000L,
                t + 290,
                t + detailNs / 1_000_000L,
                "DETAIL_VERIFIED",
                200_000_001L,
                400_000_000L,
                detailNs,
                t + 295);
    }

    private static Arrival failure(int status, String outcome) {
        boolean sent = !"NOT_SENT".equals(outcome);
        return new Arrival(
                2,
                null,
                START,
                sent ? START : null,
                null,
                status,
                outcome,
                false,
                null,
                null,
                false,
                null,
                null,
                0,
                sent ? 0L : null,
                null,
                null,
                "DETAIL_NOT_OBSERVED",
                null,
                null,
                null,
                null);
    }

    private static Sample sample(String type, long offsetMs, boolean valid) {
        long planned = START + offsetMs;
        long offsetNs = (20_000 + offsetMs) * 1_000_000L;
        long scheduled = ROUND_NANOS + offsetNs;
        return new Sample(
                new Event(type, 1, offsetNs),
                3,
                planned,
                planned + 2,
                planned + 91,
                valid ? 200 : 503,
                valid,
                valid ? "OK" : "503",
                null,
                null,
                null,
                null,
                0,
                scheduled + 2_000_000L,
                scheduled + 90_000_001L);
    }
}
