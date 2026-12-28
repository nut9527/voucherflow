package com.example.voucherflow;

import com.example.voucherflow.CommitClockEvidence.Phase;
import com.example.voucherflow.QueuedClaimLoadCheck.ClientClock;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.regex.Pattern;
import tools.jackson.databind.ObjectMapper;

/**
 * Diagnostic observations only. Never substitute these bounds for the admission or commit clocks.
 */
final class ContainerClockDiagnostics {
    private static final Pattern SAMPLE = Pattern.compile("VF_LOAD_RESOURCES \\d+ (\\{.*})$");
    private final Map<Path, Long> logStarts = new LinkedHashMap<>();
    private final ConcurrentLinkedQueue<Call> redis = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<Call> mysql = new ConcurrentLinkedQueue<>();

    // Peers live across warmup and multiple rounds. Select the new log bytes even if calibration
    // failed.
    ContainerClockDiagnostics(List<Path> workers, Path hotApi) throws IOException {
        var logs = new ArrayList<>(workers);
        logs.add(hotApi);
        for (Path log : logs) logStarts.put(log, Files.exists(log) ? Files.size(log) : 0L);
    }

    private record Call(Phase phase, long before, long after, Long sourceUs, String reason) {}

    private record Peer(
            long startNanos,
            long endNanos,
            long beforeMs,
            long afterMs,
            Long redisMicros,
            String reason) {}

    void redis(Phase phase, long beforeEpochNs, long afterEpochNs, Long micros, String reason) {
        redis.add(new Call(phase, beforeEpochNs, afterEpochNs, micros, reason));
    }

    void mysql(long beforeNanos, long afterNanos, Long micros) {
        mysql.add(new Call(null, beforeNanos, afterNanos, micros, null));
    }

    record Reading(
            Phase phase,
            Long relativeMs,
            long durationNanos,
            Long sourceUs,
            Long lowerUs,
            Long upperUs,
            Long wallMinusElapsedUs,
            String reason) {}

    record Series(
            String difference,
            int localUnitNs,
            int sourceUnitNs,
            Long firstMs,
            Long lastMs,
            int bounded,
            int over50Ms,
            List<Reading> readings) {}

    record Report(
            Reading redisAnchor,
            Series driverRedis,
            Series driverMysql,
            Map<String, Series> peers) {}

    Report report(ClientClock clock, long hotStartMs, ObjectMapper json) throws IOException {
        var db =
                mysql.stream()
                        .map(
                                c ->
                                        driver(
                                                new Call(
                                                        null,
                                                        clock.epochNanos(c.before),
                                                        clock.epochNanos(c.after),
                                                        c.sourceUs,
                                                        null),
                                                hotStartMs))
                        .toList();
        var times =
                redis.stream()
                        .sorted(Comparator.comparingLong(Call::before))
                        .map(c -> driver(c, hotStartMs))
                        .toList();
        var anchor =
                times.stream()
                        .filter(r -> r.phase == Phase.DURING && r.reason == null)
                        .min(Comparator.comparingLong(Reading::durationNanos))
                        .orElse(null);
        var peers = new LinkedHashMap<String, Series>();
        for (var entry : logStarts.entrySet()) {
            var values = readPeers(entry.getKey(), entry.getValue(), json);
            var samples = values.stream().map(v -> peer(v, values.getFirst(), anchor)).toList();
            peers.put(
                    entry.getKey().getFileName().toString(),
                    series("peerWall-redis", 1_000_000, samples));
        }
        return new Report(
                anchor,
                series("clientMonotonic-redis", 1, times),
                series("clientMonotonic-mysql", 1, db),
                peers);
    }

    private static Series series(String difference, int unitNs, List<Reading> values) {
        var positions =
                values.stream()
                        .map(Reading::relativeMs)
                        .filter(java.util.Objects::nonNull)
                        .toList();
        return new Series(
                difference,
                unitNs,
                1_000,
                positions.isEmpty() ? null : positions.getFirst(),
                positions.isEmpty() ? null : positions.getLast(),
                (int) values.stream().filter(v -> v.lowerUs != null).count(),
                (int) values.stream().filter(v -> v.durationNanos > 50_000_000L).count(),
                values);
    }

    private static Reading driver(Call c, long hotStartMs) {
        return reading(
                c.phase,
                Math.floorDiv(c.before, 1_000_000L) - hotStartMs,
                c.after - c.before,
                c.sourceUs,
                Math.floorDiv(c.before, 1000),
                Math.ceilDiv(c.after, 1000),
                null,
                c.reason);
    }

    private static Reading peer(Peer p, Peer first, Reading anchor) {
        // Approximate placement on the Redis timeline only. Never compare nanoTime origins between
        // JVMs.
        Long relative =
                anchor == null || p.redisMicros == null
                        ? null
                        : anchor.relativeMs + Math.floorDiv(p.redisMicros - anchor.sourceUs, 1000);
        long drift =
                (p.beforeMs - first.beforeMs) * 1000
                        - Math.floorDiv(p.startNanos - first.startNanos, 1000);
        return reading(
                null,
                relative,
                p.endNanos - p.startNanos,
                p.redisMicros,
                p.beforeMs * 1000,
                (p.afterMs + 1) * 1000,
                drift,
                p.afterMs < p.beforeMs ? "WALL_REVERSED" : p.reason);
    }

    private static Reading reading(
            Phase phase,
            Long relative,
            long duration,
            Long source,
            long beforeUs,
            long afterUs,
            Long drift,
            String reason) {
        if (reason == null && source == null) reason = "NO_TIME";
        if (duration < 0) reason = "INVALID_DURATION";
        if (reason != null)
            return new Reading(phase, relative, duration, source, null, null, drift, reason);
        // TIME and UTC_TIMESTAMP(6) truncate to microseconds. Keep even the wide intervals of slow
        // calls.
        return new Reading(
                phase,
                relative,
                duration,
                source,
                beforeUs - source - 1,
                afterUs - source,
                drift,
                null);
    }

    private static List<Peer> readPeers(Path path, long offset, ObjectMapper json)
            throws IOException {
        var result = new ArrayList<Peer>();
        if (!Files.isRegularFile(path)) return result;
        try (var stream = Files.newInputStream(path)) {
            stream.skipNBytes(offset);
            var reader =
                    new BufferedReader(new InputStreamReader(stream, StandardCharsets.ISO_8859_1));
            for (String line; (line = reader.readLine()) != null; ) {
                var marker = SAMPLE.matcher(line);
                if (!marker.find()) continue;
                var sample = json.readTree(marker.group(1)).path("peerClock");
                if (sample.isObject()) result.add(json.treeToValue(sample, Peer.class));
            }
        }
        return result;
    }
}
