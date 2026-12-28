package com.example.voucherflow;

import com.example.voucherflow.InboxBatchDiagnostics.Timings;
import com.example.voucherflow.QueuedIngressDiagnostics.ResourceSample;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * All intervals and event buckets use the hot JVM's monotonic clock. No request keys are needed.
 */
final class RequestResumeDiagnostics {
    private static final long MS = 1_000_000L;
    private static final long SECOND = 1000 * MS;
    private static final Pattern DISPATCH =
            Pattern.compile("VF_DISPATCH (\\d+) (-?\\d+) (\\d+) (-?\\d+) (-1|\\d+) (\\d+) (\\d+)");
    private static final Pattern REDIS = Pattern.compile("VF_REDIS_RESUME (-?\\d+) (\\d+) (\\d+)");
    private static final Pattern SQL =
            Pattern.compile(
                    "VF_INBOX_SIGNAL (MATCHED|RETRIED|READY|UNPAIRED|QUEUE_FULL|FAILED|WITHDRAWN|TIMEOUT|INTERRUPTED)"
                            + " (-?\\d+) (\\d+) (\\d+) (\\d+)");

    record Summary(
            long missed,
            Timings platformLate,
            Timings virtualStart,
            Timings probeCost,
            Timings redisCommand,
            Timings redisResume,
            Map<String, Integer> sqlOutcomes,
            Timings sqlQueue,
            Timings sqlTransaction,
            Timings sqlResume,
            Map<String, Integer> sqlLongest) {}

    record Resource(
            long relativeMs,
            Long elapsedMs,
            Long active,
            Long depth,
            Long gcDeltaMs,
            Long jitDeltaMs) {}

    record Report(
            String alignment,
            Double maxClockDifferenceMs,
            int malformed,
            Summary opening,
            Summary steady,
            Summary window,
            Map<Long, Summary> bySecond,
            List<Resource> resources) {}

    private final long origin, duration;
    private final Group opening = new Group(), steady = new Group(), window = new Group();
    private final Map<Long, Group> seconds = new TreeMap<>();
    private int malformed;
    private long maxDifference;

    private RequestResumeDiagnostics(long origin, long duration) {
        this.origin = origin;
        this.duration = duration;
    }

    static Report report(
            Path log,
            List<ResourceSample> resources,
            long startMs,
            long endMs,
            CommitClockEvidence.Bounds clock)
            throws IOException {
        try (var lines = Files.lines(log, StandardCharsets.ISO_8859_1)) {
            return report(lines::iterator, resources, startMs, endMs, clock);
        }
    }

    static Report report(
            Iterable<String> lines,
            List<ResourceSample> resources,
            long startMs,
            long endMs,
            CommitClockEvidence.Bounds clock) {
        if (!clock.valid()) return unavailable("INVALID_CLOCK");
        var anchor =
                resources.stream()
                        .filter(s -> s.metrics().path("monotonicNanos").isIntegralNumber())
                        .min(Comparator.comparingLong(s -> Math.abs(s.relativeMs())))
                        .orElse(null);
        if (anchor == null) return unavailable("NO_ANCHOR");
        long origin = anchor.metrics().path("monotonicNanos").asLong() - anchor.relativeMs() * MS;
        var report = new RequestResumeDiagnostics(origin, (endMs - startMs) * MS);
        long offset = (clock.lowerClientOffsetMs() + clock.upperClientOffsetMs()) / 2;
        for (String line : lines) {
            int i = line.indexOf("VF_");
            if (i < 0 || i > 0 && !Character.isWhitespace(line.charAt(i - 1))) continue;
            if (!line.startsWith("VF_DISPATCH ", i)
                    && !line.startsWith("VF_REDIS_RESUME ", i)
                    && !line.startsWith("VF_INBOX_SIGNAL ", i)) continue;
            try {
                report.accept(line.substring(i), startMs - offset);
            } catch (IllegalArgumentException | ArithmeticException invalid) {
                report.malformed++;
            }
        }
        var buckets = new TreeMap<Long, Summary>();
        report.seconds.forEach((second, group) -> buckets.put(second, group.summary()));
        var gauges = report.resources(resources);
        return new Report(
                "HOT_MONOTONIC",
                report.maxDifference / (double) MS,
                report.malformed,
                report.opening.summary(),
                report.duration >= 40 * SECOND ? report.steady.summary() : null,
                report.window.summary(),
                buckets,
                gauges);
    }

    private static Report unavailable(String why) {
        return new Report(why, null, 0, null, null, null, Map.of(), List.of());
    }

    private List<Resource> resources(List<ResourceSample> samples) {
        var rows = new ArrayList<Resource>();
        ResourceSample previous = null;
        long last = 0;
        for (var sample : samples) {
            var time = sample.metrics().path("monotonicNanos");
            if (!time.isIntegralNumber()) continue;
            long relative = time.asLong() - origin;
            long ms = Math.floorDiv(relative, MS);
            if (relative >= 0 && relative < duration) {
                maxDifference =
                        Math.max(maxDifference, Math.abs(relative - sample.relativeMs() * MS));
                boolean ordered = previous != null && ms > last;
                rows.add(
                        new Resource(
                                ms,
                                ordered ? ms - last : null,
                                gauge(sample, "httpActive"),
                                gauge(sample, "inboxDepth"),
                                ordered ? delta(previous, sample, "gcMs") : null,
                                ordered ? delta(previous, sample, "jitMs") : null));
            }
            previous = sample;
            last = ms;
        }
        return rows;
    }

    private static Long gauge(ResourceSample sample, String key) {
        var node = sample.metrics().path(key);
        return node.isIntegralNumber() ? node.asLong() : null;
    }

    private static Long delta(ResourceSample previous, ResourceSample sample, String key) {
        Long before = gauge(previous, key), after = gauge(sample, key);
        return before == null || after == null || after < before ? null : after - before;
    }

    private void accept(String line, long sourceStartMs) {
        if (line.startsWith("VF_DISPATCH ")) {
            var m = DISPATCH.matcher(line);
            if (!m.matches()) throw new IllegalArgumentException();
            long epoch = Long.parseLong(m.group(1)), wake = Long.parseLong(m.group(2));
            long late = Long.parseLong(m.group(3)), submit = Long.parseLong(m.group(4));
            long delay = Long.parseLong(m.group(5)), cost = Long.parseLong(m.group(6));
            long missed = Long.parseLong(m.group(7));
            if (delay < 0 ? submit != 0 || missed == 0 : submit - wake < 0 || submit - wake > cost)
                throw new IllegalArgumentException();
            add(
                    wake,
                    group -> {
                        group.platformLate.add(late);
                        group.probeCost.add(cost);
                        group.missed += missed;
                        long diff = wake - origin - (epoch - sourceStartMs) * MS;
                        maxDifference = Math.max(maxDifference, Math.abs(diff));
                    });
            if (delay >= 0) add(submit, group -> group.virtualStart.add(delay));
        } else if (line.startsWith("VF_REDIS_RESUME ")) {
            var m = REDIS.matcher(line);
            if (!m.matches()) throw new IllegalArgumentException();
            long resume = Long.parseLong(m.group(2)), command = Long.parseLong(m.group(3));
            add(
                    Long.parseLong(m.group(1)),
                    group -> {
                        group.redisCommand.add(command);
                        group.redisResume.add(resume);
                    });
        } else {
            var m = SQL.matcher(line);
            if (!m.matches()) throw new IllegalArgumentException();
            String result = m.group(1);
            long queue = Long.parseLong(m.group(3)),
                    tx = Long.parseLong(m.group(4)),
                    resume = Long.parseLong(m.group(5));
            boolean paired = result.equals("MATCHED") || result.equals("RETRIED");
            if (!paired && (queue != 0 || tx != 0 || resume != 0))
                throw new IllegalArgumentException();
            add(
                    Long.parseLong(m.group(2)),
                    group -> {
                        group.outcomes.merge(result, 1, Integer::sum);
                        if (!paired) return;
                        group.queue.add(queue);
                        group.tx.add(tx);
                        group.sqlResume.add(resume);
                        String longest =
                                queue >= Math.max(tx, resume)
                                        ? "queue"
                                        : tx >= resume ? "transaction" : "resume";
                        group.longest.merge(longest, 1, Integer::sum);
                    });
        }
    }

    private void add(long time, java.util.function.Consumer<Group> accept) {
        long relative = time - origin;
        if (relative < 0 || relative >= duration) return;
        long second = relative / SECOND;
        accept.accept(window);
        accept.accept(seconds.computeIfAbsent(second, ignored -> new Group()));
        if (second < 10) accept.accept(opening);
        if (second >= 30 && second < 40) accept.accept(steady);
    }

    private static final class Group {
        private final List<Long> platformLate = new ArrayList<>(),
                virtualStart = new ArrayList<>(),
                probeCost = new ArrayList<>(),
                redisCommand = new ArrayList<>(),
                redisResume = new ArrayList<>(),
                queue = new ArrayList<>(),
                tx = new ArrayList<>(),
                sqlResume = new ArrayList<>();
        private final Map<String, Integer> outcomes = new TreeMap<>(), longest = new TreeMap<>();
        private long missed;

        Summary summary() {
            return new Summary(
                    missed,
                    Timings.of(platformLate),
                    Timings.of(virtualStart),
                    Timings.of(probeCost),
                    Timings.of(redisCommand),
                    Timings.of(redisResume),
                    outcomes,
                    Timings.of(queue),
                    Timings.of(tx),
                    Timings.of(sqlResume),
                    longest);
        }
    }
}
