package com.example.voucherflow;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Measures outcomes against everyone scheduled in a cohort, including arrivals that were never
 * sent.
 */
final class ClaimDeliveryEvidence {
    private ClaimDeliveryEvidence() {}

    record Arrival(
            long userId,
            String claimId,
            long plannedAtMs,
            Long actualSentAtMs,
            Long receiptAtMs,
            int httpStatus,
            String outcome,
            boolean accepted,
            String orderId,
            String voucherId,
            boolean persistedVoucherMatches,
            Long committedAtMs,
            Long firstVisibleAtMs,
            int polls,
            Long dispatchDelayNanos,
            Long earliestCommittedAtMs,
            Long firstDetailAtMs,
            String detailOutcome,
            Long receiptFromPlanNanos,
            Long visibleFromPlanNanos,
            Long detailFromPlanNanos,
            Long workerCommitAtMs) {}

    record Latencies(int samples, Long p50Ms, Long p95Ms, Long p99Ms, Long maxMs) {
        static Latencies of(List<Long> values) {
            if (values.isEmpty()) return new Latencies(0, null, null, null, null);
            values.sort(Long::compareTo);
            return new Latencies(
                    values.size(),
                    percentile(values, 50),
                    percentile(values, 95),
                    percentile(values, 99),
                    values.getLast());
        }

        private static long percentile(List<Long> sorted, int percent) {
            return sorted.get((int) ((sorted.size() * (long) percent + 99) / 100 - 1));
        }
    }

    record Cohort(
            int second,
            int durationSeconds,
            int planned,
            int sent,
            int accepted,
            int committed,
            int visible,
            int missingCommit,
            int missingVisible,
            int invalidTimeline,
            int issuedWithin3s,
            Latencies actualSendToCommit,
            Latencies planToCommit,
            Latencies actualSendToVisible,
            int detailsVerified,
            int detailsMissing,
            int detailsMismatched,
            Integer eligibleWithinTwoSeconds,
            Latencies planToVisible,
            Latencies actualSendToDetail,
            Latencies planToDetail,
            Latencies actualSendToReceipt,
            Latencies planToReceipt,
            Map<String, Integer> failureCounts) {
        boolean withinTwoSeconds() {
            return planned > 0
                    && planned == sent
                    && planned == accepted
                    && planned == committed
                    && planned == visible
                    && planned == detailsVerified
                    && invalidTimeline == 0
                    && eligibleWithinTwoSeconds != null
                    && eligibleWithinTwoSeconds * 100L >= planned * 95L
                    && actualSendToDetail.p95Ms <= 2_000
                    && planToDetail.p95Ms <= 2_000
                    && actualSendToCommit.p95Ms <= 2_000
                    && planToCommit.p95Ms <= 2_000;
        }
    }

    static Cohort summarize(
            List<Arrival> arrivals, long windowStartMs, int second, int durationSeconds) {
        return summarize(arrivals, windowStartMs, second, durationSeconds, true);
    }

    static Cohort summarize(
            List<Arrival> arrivals,
            long windowStartMs,
            int second,
            int durationSeconds,
            boolean calibrated) {
        long start = windowStartMs + second * 1000L;
        long end = start + durationSeconds * 1000L;
        int planned = 0,
                sent = 0,
                accepted = 0,
                committed = 0,
                visible = 0,
                invalid = 0,
                timely = 0;
        int detailsVerified = 0, detailsMismatched = 0, timelyDetails = 0;
        var actualToCommit = new ArrayList<Long>();
        var planToCommit = new ArrayList<Long>();
        var actualToVisible = new ArrayList<Long>();
        var planToVisible = new ArrayList<Long>();
        var actualToDetail = new ArrayList<Long>();
        var planToDetail = new ArrayList<Long>();
        var actualToReceipt = new ArrayList<Long>();
        var planToReceipt = new ArrayList<Long>();
        var failures = new TreeMap<String, Integer>();
        for (var arrival : arrivals) {
            if (arrival.plannedAtMs < start || arrival.plannedAtMs >= end) continue;
            planned++;
            if (arrival.actualSentAtMs != null) sent++;
            if (arrival.accepted) accepted++;
            if (!arrival.accepted) {
                failures.merge(arrival.outcome, 1, Integer::sum);
                continue;
            }
            if (!validTimeline(arrival)) {
                invalid++;
                failures.merge("INVALID_TIMELINE", 1, Integer::sum);
                continue;
            }
            addLatency(
                    actualToReceipt,
                    planToReceipt,
                    arrival.receiptFromPlanNanos,
                    arrival.dispatchDelayNanos);
            if (arrival.persistedVoucherMatches && arrival.committedAtMs != null) {
                committed++;
                long elapsed = arrival.committedAtMs - arrival.actualSentAtMs;
                if (elapsed <= 3000) timely++;
                actualToCommit.add(elapsed);
                planToCommit.add(Math.max(0, arrival.committedAtMs - arrival.plannedAtMs));
            }
            if (arrival.persistedVoucherMatches && arrival.visibleFromPlanNanos != null) {
                visible++;
                addLatency(
                        actualToVisible,
                        planToVisible,
                        arrival.visibleFromPlanNanos,
                        arrival.dispatchDelayNanos);
            }
            if ("DETAIL_MISMATCH".equals(arrival.detailOutcome)) detailsMismatched++;
            if ("DETAIL_VERIFIED".equals(arrival.detailOutcome)) {
                detailsVerified++;
                addLatency(
                        actualToDetail,
                        planToDetail,
                        arrival.detailFromPlanNanos,
                        arrival.dispatchDelayNanos);
            }
            if (!arrival.persistedVoucherMatches)
                failures.merge("NO_MATCHING_VOUCHER", 1, Integer::sum);
            else if (!calibrated) failures.merge("CLOCK_UNAVAILABLE", 1, Integer::sum);
            else if (arrival.committedAtMs == null)
                failures.merge("MISSING_COMMIT_TIME", 1, Integer::sum);
            else if (arrival.visibleFromPlanNanos == null)
                failures.merge("FULFILLED_NOT_OBSERVED", 1, Integer::sum);
            else if (!"DETAIL_VERIFIED".equals(arrival.detailOutcome))
                failures.merge(arrival.detailOutcome, 1, Integer::sum);
            else if (elapsedMs(arrival.detailFromPlanNanos) > 2_000
                    || elapsedMs(arrival.detailFromPlanNanos - arrival.dispatchDelayNanos)
                            > 2_000) {
                failures.merge("DETAIL_AFTER_DEADLINE", 1, Integer::sum);
            } else {
                timelyDetails++;
            }
        }
        return new Cohort(
                second,
                durationSeconds,
                planned,
                sent,
                accepted,
                committed,
                visible,
                planned - committed,
                planned - visible,
                invalid,
                timely,
                Latencies.of(actualToCommit),
                Latencies.of(planToCommit),
                Latencies.of(actualToVisible),
                detailsVerified,
                planned - detailsVerified - detailsMismatched,
                detailsMismatched,
                calibrated ? timelyDetails : null,
                Latencies.of(planToVisible),
                Latencies.of(actualToDetail),
                Latencies.of(planToDetail),
                Latencies.of(actualToReceipt),
                Latencies.of(planToReceipt),
                Map.copyOf(failures));
    }

    private static boolean validTimeline(Arrival arrival) {
        if (arrival.actualSentAtMs == null
                || arrival.actualSentAtMs < arrival.plannedAtMs - 2
                || arrival.dispatchDelayNanos == null
                || arrival.dispatchDelayNanos < 0
                || arrival.receiptFromPlanNanos == null
                || arrival.receiptFromPlanNanos < arrival.dispatchDelayNanos
                || (arrival.visibleFromPlanNanos != null
                        && arrival.visibleFromPlanNanos < arrival.receiptFromPlanNanos)
                || (arrival.detailFromPlanNanos != null
                        && (arrival.visibleFromPlanNanos == null
                                || arrival.detailFromPlanNanos < arrival.visibleFromPlanNanos))
                || ("DETAIL_VERIFIED".equals(arrival.detailOutcome)
                        && arrival.detailFromPlanNanos == null)) return false;
        if (!arrival.persistedVoucherMatches || arrival.committedAtMs == null) return true;
        return arrival.earliestCommittedAtMs != null
                && arrival.earliestCommittedAtMs <= arrival.committedAtMs
                && arrival.committedAtMs >= arrival.actualSentAtMs
                && (arrival.firstVisibleAtMs == null
                        || arrival.earliestCommittedAtMs <= arrival.firstVisibleAtMs);
    }

    private static void addLatency(
            List<Long> actual, List<Long> planned, long fromPlan, long dispatchDelay) {
        actual.add(elapsedMs(fromPlan - dispatchDelay));
        planned.add(elapsedMs(fromPlan));
    }

    private static long elapsedMs(long nanos) {
        return Math.ceilDiv(nanos, 1_000_000);
    }
}
