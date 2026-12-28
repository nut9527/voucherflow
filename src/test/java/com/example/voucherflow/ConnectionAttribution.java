package com.example.voucherflow;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import vfload.LeaseTiming.Sample;

/**
 * Uses monotonic durations for leases and wall time to align two processes on the same test host.
 */
final class ConnectionAttribution {
    private static final long SECOND = TimeUnit.SECONDS.toNanos(1);
    private static final Pattern LEASE =
            Pattern.compile("VF_LEASE (queuedWorker|workerOther) (\\d+) (\\d+) (-?\\d+)$");

    private static final class Flow {
        final List<Long> waits = new ArrayList<>();
        final List<Long> holds = new ArrayList<>();
        final List<Long> failedWaits = new ArrayList<>();

        Map<String, Object> report() {
            var stats = new LinkedHashMap<String, Object>();
            stats.put("borrows", holds.size());
            stats.put("heldConnectionMs", totalMs(holds));
            stats.put("p95HoldMs", p95Ms(holds));
            stats.put("acquireWaitMs", totalMs(waits));
            stats.put("p95AcquireWaitMs", p95Ms(waits));
            stats.put("failedCheckouts", failedWaits.size());
            stats.put("failedWaitMs", totalMs(failedWaits));
            return stats;
        }
    }

    static Map<String, Object> report(
            Collection<Sample> api, List<Path> logs, long startMs, long endMs) throws IOException {
        var samples = new ArrayList<>(api);
        for (var log : logs) {
            try (var reader = Files.newBufferedReader(log, StandardCharsets.ISO_8859_1)) {
                String line;
                while ((line = reader.readLine()) != null) {
                    var m = LEASE.matcher(line);
                    if (m.find())
                        samples.add(
                                new Sample(
                                        m.group(1),
                                        Long.parseLong(m.group(2)),
                                        Long.parseLong(m.group(3)),
                                        Long.parseLong(m.group(4))));
                }
            }
        }

        var flows = new TreeMap<String, Flow>();
        var bySecond = new TreeMap<Long, Map<String, Long>>();
        // Include fully completed leases in the measured window; exclude preheat and receipt
        // verification.
        long duration = TimeUnit.MILLISECONDS.toNanos(endMs - startMs);
        for (var sample : samples) {
            long begin = TimeUnit.MILLISECONDS.toNanos(sample.acquiredEpochMs() - startMs);
            if (begin < 0 || begin >= duration) continue;
            var flow = flows.computeIfAbsent(sample.flow(), k -> new Flow());
            if (sample.heldNanos() < 0) {
                flow.failedWaits.add(sample.waitNanos());
                continue;
            }
            long end = begin + sample.heldNanos();
            if (end > duration) continue;
            flow.waits.add(sample.waitNanos());
            flow.holds.add(sample.heldNanos());
            while (begin < end) {
                long second = begin / SECOND;
                long next = Math.min((second + 1) * SECOND, end);
                bySecond.computeIfAbsent(second, k -> new TreeMap<>())
                        .merge(sample.flow(), next - begin, Long::sum);
                begin = next;
            }
        }
        var totals = new TreeMap<String, Object>();
        flows.forEach((name, flow) -> totals.put(name, flow.report()));
        var occupancy = new TreeMap<Long, Map<String, Double>>();
        bySecond.forEach(
                (second, nanos) -> {
                    var ms = new TreeMap<String, Double>();
                    nanos.forEach((name, value) -> ms.put(name, value / 1_000_000.0));
                    occupancy.put(second, ms);
                });
        return Map.of(
                "startEpochMs",
                startMs,
                "endEpochMs",
                endMs,
                "byFlow",
                totals,
                "heldMsBySecond",
                occupancy);
    }

    private static double totalMs(List<Long> values) {
        return values.stream().mapToLong(Long::longValue).sum() / 1_000_000.0;
    }

    private static Double p95Ms(List<Long> values) {
        if (values.isEmpty()) return null;
        Collections.sort(values);
        return values.get((int) Math.ceil(values.size() * .95) - 1) / 1_000_000.0;
    }
}
