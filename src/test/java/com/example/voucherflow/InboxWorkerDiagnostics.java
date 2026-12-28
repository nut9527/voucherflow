package com.example.voucherflow;

import com.example.voucherflow.QueuedIngressDiagnostics.ResourceWindow;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Per-process counter deltas bracketing the hot window. Endpoints are relative to the resource
 * window origin.
 */
record InboxWorkerDiagnostics(
        boolean available,
        long hotStartMs,
        long hotEndMs,
        Map<String, Long> totals,
        Map<String, Peer> peers) {
    private static final List<String> WORKER =
            List.of(
                    "received",
                    "queued",
                    "dequeued",
                    "scans",
                    "scanned",
                    "hint.empty",
                    "hint.batches",
                    "hint.rows",
                    "scan.empty",
                    "scan.batches",
                    "scan.rows",
                    "misses",
                    "full",
                    "errors");
    private static final List<String> HOT_API = List.of("directed", "broadcast");

    record Peer(Long firstMs, Long lastMs, Map<String, Long> counts, String unavailableReason) {}

    static InboxWorkerDiagnostics report(
            ResourceWindow resources, int workers, long hotOffsetMs, int hotSeconds) {
        long end = hotOffsetMs + hotSeconds * 1_000L;
        var peers = new LinkedHashMap<String, Peer>();
        for (int i = 1; i <= workers; i++) {
            String name = "queued-worker-" + i + ".log";
            peers.put(name, delta(resources, name, WORKER, hotOffsetMs, end));
        }
        String hot = "queued-hot-api.log";
        peers.put(hot, delta(resources, hot, HOT_API, hotOffsetMs, end));
        boolean available =
                workers > 0
                        && hotSeconds > 0
                        && peers.values().stream()
                                .allMatch(peer -> peer.unavailableReason() == null);
        var totals = new LinkedHashMap<String, Long>();
        if (available) {
            for (var peer : peers.values())
                peer.counts().forEach((key, value) -> totals.merge(key, value, Long::sum));
        }
        return new InboxWorkerDiagnostics(available, hotOffsetMs, end, totals, peers);
    }

    private static Peer delta(
            ResourceWindow resources, String name, List<String> keys, long start, long end) {
        var coverage = resources.coverage().get(name);
        if (coverage == null || !coverage.clockValid() || coverage.backwards() != 0)
            return new Peer(null, null, Map.of(), "MISSING_OR_INVALID_CLOCK");
        var samples = resources.samples().getOrDefault(name, List.of());
        int first = -1, last = -1;
        for (int i = 0; i < samples.size(); i++) {
            long ms = samples.get(i).relativeMs();
            if (ms >= start - 2_000 && ms <= start) first = i;
            // Take the last sample in the two-second tail so final in-flight batches can complete.
            if (ms >= end && ms <= end + 2_000) last = i;
        }
        Long from = first < 0 ? null : samples.get(first).relativeMs();
        Long to = last < 0 ? null : samples.get(last).relativeMs();
        if (first < 0 || last <= first) return new Peer(from, to, Map.of(), "WINDOW_NOT_COVERED");

        var counts = new LinkedHashMap<String, Long>();
        for (String key : keys) {
            long initial = 0, previous = 0;
            // Check intervening samples too. A restarted process may have caught up by the last
            // sample.
            for (int i = first; i <= last; i++) {
                var value = samples.get(i).metrics().path("inboxWorker").path(key);
                if (!value.isIntegralNumber() || !value.canConvertToLong() || value.asLong() < 0)
                    return new Peer(from, to, Map.of(), "MISSING_OR_INVALID_COUNTER " + key);
                long current = value.asLong();
                if (current < previous) return new Peer(from, to, Map.of(), "COUNTER_RESET " + key);
                if (i == first) initial = current;
                previous = current;
            }
            counts.put(key, previous - initial);
        }
        return new Peer(from, to, counts, null);
    }
}
