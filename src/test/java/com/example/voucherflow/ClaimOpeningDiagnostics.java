package com.example.voucherflow;

import com.example.voucherflow.ClaimDeliveryEvidence.Arrival;
import com.example.voucherflow.ClaimDeliveryEvidence.Latencies;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** 首十秒按计划发起分组。只有 sentInSecond 使用发压端实际发送的单调时钟分桶。 */
final class ClaimOpeningDiagnostics {
    private ClaimOpeningDiagnostics() {}

    record Second(
            int second,
            int planned,
            int sent,
            long sentInSecond,
            int accepted,
            int receiptsOver200Ms,
            Latencies dispatchDelay,
            Latencies planToReceipt,
            Latencies actualSendToReceipt,
            int detailsVerified,
            Integer eligibleWithinTwoSeconds,
            Latencies planToDetail,
            Map<String, Integer> failureCounts) {}

    static List<Second> summarize(
            List<Arrival> arrivals,
            long hotWindowStartMs,
            int hotDurationSeconds,
            Map<Long, Long> sendsBySecond) {
        return summarize(arrivals, hotWindowStartMs, hotDurationSeconds, sendsBySecond, true);
    }

    static List<Second> summarize(
            List<Arrival> arrivals,
            long hotWindowStartMs,
            int hotDurationSeconds,
            Map<Long, Long> sendsBySecond,
            boolean calibrated) {
        int seconds = Math.min(10, hotDurationSeconds);
        var groups = new ArrayList<List<Arrival>>(seconds);
        for (int i = 0; i < seconds; i++) groups.add(new ArrayList<>());
        for (var arrival : arrivals) {
            long second = Math.floorDiv(arrival.plannedAtMs() - hotWindowStartMs, 1_000L);
            if (second >= 0 && second < seconds) groups.get((int) second).add(arrival);
        }
        var opening = new ArrayList<Second>(seconds);
        for (int i = 0; i < seconds; i++) {
            var group = groups.get(i);
            var cohort = ClaimDeliveryEvidence.summarize(group, hotWindowStartMs, i, 1, calibrated);
            var dispatch = new ArrayList<Long>(cohort.sent());
            int slow = 0;
            for (var arrival : group) {
                Long delay = arrival.dispatchDelayNanos();
                if (arrival.actualSentAtMs() == null || delay == null || delay < 0) continue;
                dispatch.add(Math.ceilDiv(delay, 1_000_000L));
                Long receipt = arrival.receiptFromPlanNanos();
                if (arrival.accepted()
                        && receipt != null
                        && receipt >= delay
                        && receipt > 200_000_000L) slow++;
            }
            opening.add(
                    new Second(
                            i,
                            cohort.planned(),
                            cohort.sent(),
                            sendsBySecond.getOrDefault((long) i, 0L),
                            cohort.accepted(),
                            slow,
                            Latencies.of(dispatch),
                            cohort.planToReceipt(),
                            cohort.actualSendToReceipt(),
                            cohort.detailsVerified(),
                            cohort.eligibleWithinTwoSeconds(),
                            cohort.planToDetail(),
                            cohort.failureCounts()));
        }
        return opening;
    }
}
