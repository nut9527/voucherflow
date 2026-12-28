package com.example.voucherflow;

import com.example.voucherflow.queue.ClaimCommand;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** 超时、批次和回执日志可能乱序。用活动与用户推导的领取号关联，不能依赖客户端收到 202。 */
final class InboxTimeoutDiagnostics {
    private static final Pattern TIMEOUT =
            Pattern.compile("VF_INBOX_TIMEOUT (\\d+) ([0-9a-f-]{36}) (true|false)$");

    record Attempt(long sourceEpochMs, long totalNanos, int attempt, String outcome) {}

    private record Timeout(long sourceEpochMs, String claimId, boolean withdrawn) {}

    record Trace(
            String claimId,
            long timeoutSourceEpochMs,
            boolean withdrawn,
            List<Attempt> attempts,
            Long responseAtMs,
            String response,
            boolean accepted,
            boolean hasOrder,
            boolean hasVoucher,
            Long workerCommitAtMs,
            String detailOutcome) {}

    private final List<Timeout> timeouts = new ArrayList<>();
    private final Map<String, List<Attempt>> attempts = new HashMap<>();

    void accept(String line) {
        if (!line.contains("VF_INBOX_TIMEOUT")) return;
        var m = TIMEOUT.matcher(line);
        if (m.find())
            timeouts.add(
                    new Timeout(
                            Long.parseLong(m.group(1)),
                            m.group(2),
                            Boolean.parseBoolean(m.group(3))));
    }

    void batch(
            List<String> claimIds,
            long sourceEpochMs,
            long totalNanos,
            int attempt,
            String outcome) {
        var timing = new Attempt(sourceEpochMs, totalNanos, attempt, outcome);
        for (String id : claimIds)
            attempts.computeIfAbsent(id, ignored -> new ArrayList<>(1)).add(timing);
    }

    List<Trace> report(long campaign, List<ClaimDeliveryEvidence.Arrival> arrivals) {
        if (timeouts.isEmpty()) return List.of();
        var requests = new HashMap<String, ClaimDeliveryEvidence.Arrival>();
        for (var a : arrivals) requests.put(ClaimCommand.idFor(campaign, a.userId()).toString(), a);
        var result = new ArrayList<Trace>();
        for (var t : timeouts) {
            var a = requests.get(t.claimId);
            if (a == null) continue; // Warmup or a different round on the same API.
            // A retry may log before the first attempt unwinds.
            var ordered =
                    attempts.getOrDefault(t.claimId, List.of()).stream()
                            .sorted(Comparator.comparingInt(Attempt::attempt))
                            .toList();
            result.add(
                    new Trace(
                            t.claimId,
                            t.sourceEpochMs,
                            t.withdrawn,
                            ordered,
                            a.receiptAtMs(),
                            a.outcome(),
                            a.accepted(),
                            a.orderId() != null,
                            a.voucherId() != null,
                            a.workerCommitAtMs(),
                            a.detailOutcome()));
        }
        return result;
    }
}
