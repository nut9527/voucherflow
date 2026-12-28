package com.example.voucherflow;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** 直领通过 Redis 准入后开始计时，按同一宿主机上的请求开始时刻归属轮次。 */
final class StoreClaimDiagnostics {
    private static final Pattern TRACE =
            Pattern.compile(
                    "VF_DIRECT_CLAIM (\\d+) (direct|supplier) (ok|rejected|error)"
                            + " (\\d+) (\\d+) (\\d+) (\\d+) (\\d+) (\\d+)$");
    private static final Pattern STAGE =
            Pattern.compile(
                    "VF_DIRECT_STAGE_NS (\\d+) (direct|supplier) (ok|rejected|error)"
                            + " (-?\\d+)".repeat(19)
                            + "$");
    private static final List<String> PHASES =
            List.of(
                    "campaign",
                    "lookup",
                    "stock",
                    "orders",
                    "ledger",
                    "vouchers",
                    "notifications",
                    "other",
                    "commit",
                    "tail");

    private StoreClaimDiagnostics() {}

    record Timings(int samples, Double p95Ms, Double p99Ms, Double maxMs) {
        static Timings of(List<Long> nanos) {
            int size = nanos.size();
            if (size == 0) return new Timings(0, null, null, null);
            nanos.sort(Long::compare);
            return new Timings(
                    size,
                    nanos.get(Math.ceilDiv(size * 95, 100) - 1) / 1_000_000.0,
                    nanos.get(Math.ceilDiv(size * 99, 100) - 1) / 1_000_000.0,
                    nanos.getLast() / 1_000_000.0);
        }
    }

    record Summary(
            int ok,
            int rejected,
            int errors,
            long acquires,
            long attempts,
            Long longestHoldStartOffsetMs,
            Timings permitWait,
            Timings permitHeld,
            Timings acquire,
            Timings transaction,
            Timings rejectedWait) {}

    record SlowCall(
            long offsetMs,
            String outcome,
            long waitNs,
            long heldNs,
            long acquireNs,
            long transactionNs,
            int attempts,
            int active,
            int waiting,
            long firstConnectionId,
            Map<String, Long> stagesNs) {}

    record Stages(
            int traces,
            int ok,
            int missingConnectionId,
            int peakActive,
            int peakWaiting,
            Map<String, Timings> timings,
            List<SlowCall> slowOrFailed) {}

    static Map<String, Object> report(Path log, long fromEpochMs, long toEpochMs)
            throws IOException {
        var direct = new Flow();
        var supplier = new Flow();
        try (var reader = Files.newBufferedReader(log, StandardCharsets.ISO_8859_1)) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.contains("VF_DIRECT_STAGE_NS ")) {
                    var detail = STAGE.matcher(line);
                    if (!detail.find()) continue;
                    long start = Long.parseLong(detail.group(1));
                    if (start >= fromEpochMs && start < toEpochMs)
                        (detail.group(2).equals("direct") ? direct : supplier)
                                .stage(detail, start - fromEpochMs);
                    continue;
                }
                var match = TRACE.matcher(line);
                if (!match.find()) continue;
                long started = Long.parseLong(match.group(1));
                if (started < fromEpochMs || started >= toEpochMs) continue;
                var flow = match.group(2).equals("direct") ? direct : supplier;
                flow.add(match, started - fromEpochMs);
            }
        }
        var report = new LinkedHashMap<String, Object>();
        report.put("direct", direct.summary());
        report.put("supplier", supplier.summary());
        if (direct.traces > 0) report.put("directStages", direct.stages());
        if (supplier.traces > 0) report.put("supplierStages", supplier.stages());
        return report;
    }

    private static final class Flow {
        private final List<Long> waits = new ArrayList<>();
        private final List<Long> holds = new ArrayList<>();
        private final List<Long> borrows = new ArrayList<>();
        private final List<Long> transactions = new ArrayList<>();
        private final List<Long> rejectedWaits = new ArrayList<>();
        private int ok, errors;
        private long acquires, attempts, longestHold;
        private Long longestHoldStartOffsetMs;
        private int traces, successful, missing, active = -1, waiting = -1;
        private final Map<String, List<Long>> phases = new LinkedHashMap<>();
        private final List<SlowCall> slow = new ArrayList<>();

        void stage(Matcher m, long offsetMs) {
            traces++;
            long held = Long.parseLong(m.group(5));
            int busy = Integer.parseInt(m.group(10)), pending = Integer.parseInt(m.group(11));
            long connection = Long.parseLong(m.group(22));
            active = Math.max(active, busy);
            waiting = Math.max(waiting, pending);
            boolean success = m.group(3).equals("ok");
            if (success) {
                successful++;
                if (connection < 0) missing++;
            }
            boolean keep = !success || held >= 100_000_000;
            var values = new LinkedHashMap<String, Long>();
            for (int i = 0; i < PHASES.size(); i++) {
                long nanos = Long.parseLong(m.group(12 + i));
                if (success && nanos > 0)
                    phases.computeIfAbsent(PHASES.get(i), k -> new ArrayList<>()).add(nanos);
                if (keep) values.put(PHASES.get(i), nanos);
            }
            if (keep)
                slow.add(
                        new SlowCall(
                                offsetMs,
                                m.group(3),
                                Long.parseLong(m.group(4)),
                                held,
                                Long.parseLong(m.group(6)),
                                Long.parseLong(m.group(7)),
                                Integer.parseInt(m.group(9)),
                                busy,
                                pending,
                                connection,
                                values));
        }

        Stages stages() {
            var times = new LinkedHashMap<String, Timings>();
            phases.forEach((key, nanos) -> times.put(key, Timings.of(nanos)));
            return new Stages(traces, successful, missing, active, waiting, times, slow);
        }

        void add(Matcher m, long offsetMs) {
            long wait = Long.parseLong(m.group(4));
            if (m.group(3).equals("rejected")) {
                rejectedWaits.add(wait);
                return;
            }
            if (m.group(3).equals("error")) {
                errors++;
                return;
            }
            ok++;
            long held = Long.parseLong(m.group(5));
            if (held > 0) {
                waits.add(wait);
                holds.add(held);
                if (held > longestHold) {
                    longestHold = held;
                    longestHoldStartOffsetMs = offsetMs;
                }
            }
            // 每次请求的重试已累加。事务耗时可能包含借连接，二者不相加。
            long calls = Long.parseLong(m.group(8));
            long tries = Long.parseLong(m.group(9));
            acquires += calls;
            attempts += tries;
            if (calls > 0) borrows.add(Long.parseLong(m.group(6)));
            if (tries > 0) transactions.add(Long.parseLong(m.group(7)));
        }

        Summary summary() {
            return new Summary(
                    ok,
                    rejectedWaits.size(),
                    errors,
                    acquires,
                    attempts,
                    longestHoldStartOffsetMs,
                    Timings.of(waits),
                    Timings.of(holds),
                    Timings.of(borrows),
                    Timings.of(transactions),
                    Timings.of(rejectedWaits));
        }
    }
}
