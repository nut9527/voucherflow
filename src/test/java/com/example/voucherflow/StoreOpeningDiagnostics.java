package com.example.voucherflow;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * Same-host store peer. Correlate time buckets, never infer a request identity from a stack trace.
 */
final class StoreOpeningDiagnostics {
    private static final Set<String> FLOWS = Set.of("direct", "supplier", "read", "redeem");
    private static final Pattern REJECTED =
            Pattern.compile("VF_DIRECT_CLAIM (\\d{1,15}) (direct|supplier) rejected(?: \\d+){6}$");
    private static final Pattern HEADER = Pattern.compile("^([0-9]{4}-\\d\\d-\\d\\dT\\S+)\\s");
    private static final String TIMEOUT = "Caused by: io.lettuce.core.RedisCommandTimeoutException";

    private StoreOpeningDiagnostics() {}

    record Delta(
            long fromMs,
            long untilMs,
            long completed,
            long failed,
            long over100Ms,
            long peakInFlight) {}

    record Report(
            boolean hostClockValid,
            Map<Long, Second> bySecond,
            List<Delta> redisIntervals,
            int unassignedTimeoutLines,
            int skippedIntervals) {}

    record Second(
            Map<String, Integer> sent,
            Map<String, Integer> failuresBySend,
            Map<String, Integer> failuresByResponse,
            Map<String, Integer> rejectedByPermitStart,
            Map<String, Integer> timeoutLog) {
        Second() {
            this(
                    new TreeMap<>(),
                    new TreeMap<>(),
                    new TreeMap<>(),
                    new TreeMap<>(),
                    new TreeMap<>());
        }
    }

    static Report report(
            Path log,
            List<QueuedClaimLoadCheck.Sample> requests,
            long hotStartMs,
            CommitClockEvidence.Bounds host,
            QueuedIngressDiagnostics.ResourceWindow resources)
            throws IOException {
        var seconds = new TreeMap<Long, Second>();
        for (long i = -2; i < 20; i++) seconds.put(i, new Second());
        for (var sample : requests) {
            String flow = sample.event().type();
            if (!FLOWS.contains(flow) || sample.startedMs() == 0) continue;
            var send = seconds.get(Math.floorDiv(sample.startedMs() - hotStartMs, 1000));
            if (send != null) send.sent.merge(flow, 1, Integer::sum);
            if (sample.valid()) continue;
            String outcome =
                    sample.status() > 0
                            ? Integer.toString(sample.status())
                            : switch (sample.code()) {
                                case "IOException",
                                                "StreamReadException",
                                                "ConnectException",
                                                "HttpTimeoutException" ->
                                        sample.code();
                                default -> "OTHER";
                            };
            String key = flow + "/" + outcome;
            if (send != null) send.failuresBySend.merge(key, 1, Integer::sum);
            var response = seconds.get(Math.floorDiv(sample.responseMs() - hotStartMs, 1000));
            if (response != null) response.failuresByResponse.merge(key, 1, Integer::sum);
        }
        if (!host.valid()) return new Report(false, seconds, List.of(), 0, 0);
        long origin = hotStartMs - (host.lowerClientOffsetMs() + host.upperClientOffsetMs()) / 2;
        int unassigned = readLog(log, origin, seconds);
        var intervals = new ArrayList<Delta>();
        int skipped = 0;
        var samples = resources.samples().getOrDefault(log.getFileName().toString(), List.of());
        for (int i = 1; i < samples.size(); i++) {
            var a = samples.get(i - 1);
            var b = samples.get(i);
            if (a.relativeMs() >= 20_000 || b.relativeMs() < -2_000) continue;
            var old = a.metrics().path("redisCommands");
            var now = b.metrics().path("redisCommands");
            if (b.relativeMs() <= a.relativeMs()
                    || b.relativeMs() - a.relativeMs() > 1500
                    || !now.path("peakInFlight").isNumber()
                    || List.of("completed", "failed", "over100Ms").stream()
                            .anyMatch(
                                    k ->
                                            !old.path(k).isNumber()
                                                    || !now.path(k).isNumber()
                                                    || old.path(k).asLong()
                                                            > now.path(k).asLong())) {
                skipped++;
                continue;
            }
            intervals.add(
                    new Delta(
                            a.relativeMs(),
                            b.relativeMs(),
                            now.path("completed").asLong() - old.path("completed").asLong(),
                            now.path("failed").asLong() - old.path("failed").asLong(),
                            now.path("over100Ms").asLong() - old.path("over100Ms").asLong(),
                            now.path("peakInFlight").asLong()));
        }
        return new Report(true, seconds, intervals, unassigned, skipped);
    }

    // Count causes separately from timestamped log records. Stack traces may repeat the same
    // exception.
    private static int readLog(Path log, long origin, Map<Long, Second> seconds)
            throws IOException {
        int unassigned = 0;
        Long second = null;
        boolean cause = false, save = false;
        try (var reader = Files.newBufferedReader(log, StandardCharsets.ISO_8859_1)) {
            for (String line; (line = reader.readLine()) != null; ) {
                var header = HEADER.matcher(line);
                if (header.find()) {
                    if (second != null) recordTimeout(seconds.get(second), cause, save);
                    cause = save = false;
                    try {
                        long ms = OffsetDateTime.parse(header.group(1)).toInstant().toEpochMilli();
                        second = Math.floorDiv(ms - origin, 1000);
                    } catch (DateTimeParseException e) {
                        second = null;
                    }
                }
                var rejected = REJECTED.matcher(line);
                if (rejected.find()) {
                    var bucket =
                            seconds.get(
                                    Math.floorDiv(
                                            Long.parseLong(rejected.group(1)) - origin, 1000));
                    if (bucket != null)
                        bucket.rejectedByPermitStart.merge(rejected.group(2), 1, Integer::sum);
                }
                if (line.stripLeading().startsWith(TIMEOUT)) {
                    cause = true;
                    if (second == null) unassigned++;
                    else if (seconds.containsKey(second))
                        seconds.get(second).timeoutLog.merge("causeLines", 1, Integer::sum);
                }
                if (line.contains("at org.springframework.session.")
                        && (line.contains(".commitSession(")
                                || line.contains("SessionRepository.save("))) save = true;
            }
        }
        if (second != null) recordTimeout(seconds.get(second), cause, save);
        return unassigned;
    }

    private static void recordTimeout(Second second, boolean cause, boolean save) {
        if (second == null || !cause) return;
        second.timeoutLog.merge("records", 1, Integer::sum);
        if (save) second.timeoutLog.merge("withSessionSaveFrame", 1, Integer::sum);
    }
}
