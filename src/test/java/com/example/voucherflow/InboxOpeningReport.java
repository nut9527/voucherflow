package com.example.voucherflow;

import com.example.voucherflow.ClaimDeliveryEvidence.Arrival;
import com.example.voucherflow.ClaimDeliveryEvidence.Latencies;
import com.example.voucherflow.QueuedClaimLoadCheck.Sample;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** 只用发压端已有数据，按热窗内的计划秒分组。sentInSecond 单独按实际发送时刻计数。 */
final class InboxOpeningReport {
    private InboxOpeningReport() {}

    private static final Pattern CONNECT =
            Pattern.compile(
                    "(?:^|/)(?:ConnectException|HttpConnectTimeoutException|BindException)(?:/|$)");

    record Second(
            int second,
            int planned,
            int sent,
            long sentInSecond,
            int accepted,
            Long planToReceiptP95Ms,
            int http429,
            int connectFailures,
            int clientWithinTwoSeconds,
            Integer eligibleWithinTwoSeconds,
            int redemptionPlanned,
            int redemptionSucceeded,
            Long planToRedemptionP95Ms) {}

    static List<Second> summarize(
            List<Arrival> arrivals,
            List<Sample> samples,
            long roundStartNanos,
            long hotStartMs,
            int seconds,
            Map<Long, Long> sendsBySecond,
            boolean calibrated) {
        var groups = new ArrayList<Group>(seconds);
        for (int i = 0; i < seconds; i++) groups.add(new Group());
        for (var arrival : arrivals) {
            long second = Math.floorDiv(arrival.plannedAtMs() - hotStartMs, 1_000L);
            if (second >= 0 && second < seconds) groups.get((int) second).add(arrival);
        }
        for (var sample : samples) {
            if (!"redeem".equals(sample.event().type())) continue;
            long second = Math.floorDiv(sample.plannedMs() - hotStartMs, 1_000L);
            if (second < 0 || second >= seconds) continue;
            var group = groups.get((int) second);
            group.redemptionPlanned++;
            if (sample.valid())
                group.redemptionMs.add(
                        Math.ceilDiv(
                                sample.receivedNanos() - roundStartNanos - sample.event().offset(),
                                1_000_000L));
        }
        var result = new ArrayList<Second>(seconds);
        for (int i = 0; i < seconds; i++) {
            var group = groups.get(i);
            var cohort =
                    ClaimDeliveryEvidence.summarize(group.arrivals, hotStartMs, i, 1, calibrated);
            result.add(
                    new Second(
                            i,
                            cohort.planned(),
                            cohort.sent(),
                            sendsBySecond.getOrDefault((long) i, 0L),
                            cohort.accepted(),
                            cohort.planToReceipt().p95Ms(),
                            group.http429,
                            group.connectFailures,
                            group.clientWithinTwoSeconds,
                            cohort.eligibleWithinTwoSeconds(),
                            group.redemptionPlanned,
                            group.redemptionMs.size(),
                            Latencies.of(group.redemptionMs).p95Ms()));
        }
        return result;
    }

    private static final class Group {
        final List<Arrival> arrivals = new ArrayList<>();
        final List<Long> redemptionMs = new ArrayList<>();
        int redemptionPlanned, http429, connectFailures, clientWithinTwoSeconds;

        void add(Arrival a) {
            arrivals.add(a);
            if (a.httpStatus() == 429) http429++;
            if (a.httpStatus() == 0 && CONNECT.matcher(a.outcome()).find()) connectFailures++;
            // 原始见券数只使用客户端单调时钟，正式口径仍由 ClaimDeliveryEvidence 校验提交边界。
            Long elapsed = a.detailFromPlanNanos();
            if (a.accepted()
                    && a.persistedVoucherMatches()
                    && "DETAIL_VERIFIED".equals(a.detailOutcome())
                    && elapsed != null
                    && elapsed >= 0
                    && elapsed <= 2_000_000_000L) clientWithinTwoSeconds++;
        }
    }
}
