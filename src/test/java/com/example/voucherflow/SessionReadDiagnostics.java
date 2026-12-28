package com.example.voucherflow;

import com.example.voucherflow.InboxBatchDiagnostics.Timings;
import com.example.voucherflow.QueuedClaimLoadCheck.Sample;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

/** Log joins are scoped to the benchmark process. No request identifiers enter the report. */
final class SessionReadDiagnostics {
    private static final Pattern LINE =
            Pattern.compile("(?<!\\S)VF_SESSION_READ ([1-9]\\d{0,8}) (.*)$");
    private static final Pattern LOOKUP =
            Pattern.compile(
                    "(\\d+) (\\d+) (NONE|HIT|MISS|TIMEOUT|CONNECTION|INVALIDATED|DATA_ACCESS|OTHER) (.+)");
    private static final Pattern OPERATION =
            Pattern.compile(
                    "(READ|RECEIPT_READ|EXISTS|HASH_WRITE|EXPIRE|SCRIPT):(MATCHED|NO_START|MULTIPLE|NO_COMPLETION|UNORDERED|FAILED)"
                            + ":(\\d+):(\\d+):(\\d+):(\\d+)");

    private final AtomicInteger next = new AtomicInteger();
    private final Map<Integer, Attempt> warmup = new ConcurrentHashMap<>();
    private final Map<Integer, Attempt> opening = new ConcurrentHashMap<>();
    private long start;

    void startWindow(long burstStartMs) {
        opening.clear();
        start = burstStartMs;
    }

    int sequence(long nowMs) {
        return start == 0 || nowMs < start + 10_000 ? next.incrementAndGet() : 0;
    }

    void record(int sequence, Sample sample) {
        long sent = sample.startedMs();
        if (start != 0 && (sent < start || sent >= start + 10_000)) return;
        // Never retain the response envelope, claim ticket, or arbitrary server error text.
        String result =
                switch (sample.code()) {
                    case "403_FORBIDDEN",
                                    "403_CSRF_INVALID",
                                    "503_RATE_LIMIT_UNAVAILABLE",
                                    "429_RATE_LIMITED" ->
                            sample.code();
                    default ->
                            sample.valid()
                                    ? "VALID_202"
                                    : sample.status() == 0
                                            ? "TRANSPORT"
                                            : "HTTP_" + sample.status();
                };
        (start == 0 ? warmup : opening).put(sequence, new Attempt(sent, result));
    }

    private record Attempt(long sentMs, String result) {}

    private record Call(
            String name, String pairing, long total, long before, long command, long after) {}

    private record Trace(int calls, long nanos, String outcome, List<Call> operations) {
        static final Trace MISSING = new Trace(0, 0, "NO_TRACE", List.of());
        static final Trace MALFORMED = new Trace(0, 0, "MALFORMED", List.of());
        static final Trace DUPLICATE = new Trace(0, 0, "DUPLICATE", List.of());
    }

    record Operation(
            Map<String, Integer> pairing,
            Timings total,
            Timings pairedTotal,
            Timings beforeCommand,
            Timings commandToCallback,
            Timings callbackToReturn,
            Map<String, Integer> longestPart) {}

    record Summary(
            int sent,
            int calls,
            Map<String, Integer> lookupAndClient,
            Timings findById,
            Map<String, Operation> operations) {}

    record Window(Summary all, Map<Long, Summary> bySendSecond) {}

    record Report(Window warmup, Window opening) {}

    Report report(Path log) throws IOException {
        try (var lines = Files.lines(log, StandardCharsets.ISO_8859_1)) {
            return report(lines::iterator);
        }
    }

    Report report(Iterable<String> lines) {
        var traces = new HashMap<Integer, Trace>();
        for (String line : lines) {
            if (!line.contains("VF_SESSION_READ ")) continue;
            var marker = LINE.matcher(line);
            if (!marker.find()) continue;
            int id = Integer.parseInt(marker.group(1));
            if (warmup.containsKey(id) || opening.containsKey(id))
                traces.merge(id, parse(marker.group(2)), (a, b) -> Trace.DUPLICATE);
        }
        long first = warmup.values().stream().mapToLong(Attempt::sentMs).min().orElse(0);
        return new Report(window(warmup, traces, first), window(opening, traces, start));
    }

    private static Trace parse(String data) {
        var lookup = LOOKUP.matcher(data);
        if (!lookup.matches()) return Trace.MALFORMED;
        try {
            int count = Integer.parseInt(lookup.group(1));
            long readNs = Long.parseLong(lookup.group(2));
            if ((count == 0) != "NONE".equals(lookup.group(3)) || (count == 0 && readNs != 0))
                return Trace.MALFORMED;
            var calls = new ArrayList<Call>();
            if (!"-".equals(lookup.group(4))) {
                for (String token : lookup.group(4).split(" ")) {
                    var op = OPERATION.matcher(token);
                    if (!op.matches()) return Trace.MALFORMED;
                    long total = Long.parseLong(op.group(3)), before = Long.parseLong(op.group(4));
                    long command = Long.parseLong(op.group(5)), after = Long.parseLong(op.group(6));
                    long sum = Math.addExact(before, Math.addExact(command, after));
                    if (sum != ("MATCHED".equals(op.group(2)) ? total : 0)) return Trace.MALFORMED;
                    calls.add(new Call(op.group(1), op.group(2), total, before, command, after));
                }
            }
            return new Trace(count, readNs, lookup.group(3), calls);
        } catch (ArithmeticException | NumberFormatException invalid) {
            return Trace.MALFORMED;
        }
    }

    private static Window window(
            Map<Integer, Attempt> clients, Map<Integer, Trace> traces, long origin) {
        var all = new Group();
        var seconds = new TreeMap<Long, Group>();
        clients.forEach(
                (id, attempt) -> {
                    var trace = traces.getOrDefault(id, Trace.MISSING);
                    all.add(attempt, trace);
                    long second = Math.floorDiv(attempt.sentMs - origin, 1000);
                    seconds.computeIfAbsent(second, ignored -> new Group()).add(attempt, trace);
                });
        var buckets = new TreeMap<Long, Summary>();
        seconds.forEach((second, group) -> buckets.put(second, group.summary()));
        return new Window(all.summary(), buckets);
    }

    private static final class Group {
        private int sent, calls;
        private final Map<String, Integer> outcomes = new TreeMap<>();
        private final List<Long> reads = new ArrayList<>();
        private final Map<String, Operations> commands = new TreeMap<>();

        void add(Attempt attempt, Trace trace) {
            sent++;
            calls += trace.calls;
            outcomes.merge(trace.outcome + "/" + attempt.result, 1, Integer::sum);
            if (trace.calls > 0) reads.add(trace.nanos);
            for (var call : trace.operations)
                commands.computeIfAbsent(call.name, ignored -> new Operations()).add(call);
        }

        Summary summary() {
            var stats = new TreeMap<String, Operation>();
            commands.forEach((key, value) -> stats.put(key, value.summary()));
            return new Summary(sent, calls, outcomes, Timings.of(reads), stats);
        }
    }

    private static final class Operations {
        private final Map<String, Integer> pairing = new TreeMap<>(), longest = new TreeMap<>();
        private final List<Long> total = new ArrayList<>(),
                paired = new ArrayList<>(),
                before = new ArrayList<>(),
                command = new ArrayList<>(),
                after = new ArrayList<>();

        void add(Call call) {
            pairing.merge(call.pairing, 1, Integer::sum);
            total.add(call.total);
            if (!"MATCHED".equals(call.pairing)) return;
            paired.add(call.total);
            before.add(call.before);
            command.add(call.command);
            after.add(call.after);
            String part =
                    call.before >= Math.max(call.command, call.after)
                            ? "beforeCommand"
                            : call.command >= call.after ? "commandToCallback" : "callbackToReturn";
            longest.merge(part, 1, Integer::sum);
        }

        Operation summary() {
            return new Operation(
                    pairing,
                    Timings.of(total),
                    Timings.of(paired),
                    Timings.of(before),
                    Timings.of(command),
                    Timings.of(after),
                    longest);
        }
    }
}
