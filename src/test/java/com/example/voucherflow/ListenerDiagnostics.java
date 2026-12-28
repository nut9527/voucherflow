package com.example.voucherflow;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * The network namespace counters cover the isolated hot container. Never equate them with failed
 * users.
 */
final class ListenerDiagnostics {
    private static final Pattern LINE = Pattern.compile("VF_HOT_LISTENER (\\d+) (.*)$");
    private static final List<String> COUNTERS =
            List.of(
                    "ListenOverflows",
                    "ListenDrops",
                    "TCPReqQFullDrop",
                    "TCPReqQFullDoCookies",
                    "SyncookiesSent");
    private static final Set<String> FAILURES =
            Set.of("REFUSED", "TIMEOUT", "RESET", "IO_ERROR", "UNAVAILABLE");

    record Point(
            long epochMs,
            Long relativeMs,
            long kernelEpochMs,
            Long kernelRelativeMs,
            double connectMs,
            String failure,
            Long listenRxQueue,
            Map<String, Long> counters,
            double sampleCostMs) {}

    record Report(boolean clockValid, int malformed, int counterResets, List<Point> samples) {}

    static Report report(
            Path log, long hotStart, long end, CommitClockEvidence.Bounds clock, ObjectMapper json)
            throws IOException {
        var points = new ArrayList<Point>();
        int malformed = 0, resets = 0;
        long offset =
                clock.valid() ? (clock.lowerClientOffsetMs() + clock.upperClientOffsetMs()) / 2 : 0;
        try (var lines = Files.newBufferedReader(log, StandardCharsets.ISO_8859_1)) {
            String line;
            while ((line = lines.readLine()) != null) {
                var m = LINE.matcher(line);
                if (!m.find()) continue;
                try {
                    long epoch = Long.parseLong(m.group(1));
                    if (clock.valid()
                            && (epoch + offset < hotStart - 2_000 || epoch + offset > end))
                        continue;
                    JsonNode row = json.readTree(m.group(2));
                    if (!row.path("kernelEpochMs").isIntegralNumber()
                            || !row.path("connectMs").isNumber()
                            || !row.path("sampleCostMs").isNumber()) {
                        malformed++;
                        continue;
                    }
                    long kernel = row.path("kernelEpochMs").asLong();
                    var counters = new LinkedHashMap<String, Long>();
                    boolean reset = false;
                    for (String key : COUNTERS) {
                        if (!row.path(key).isIntegralNumber()) continue;
                        long value = row.path(key).asLong();
                        counters.put(key, value);
                        if (!points.isEmpty()
                                && points.getLast().counters.getOrDefault(key, value) > value)
                            reset = true;
                    }
                    if (reset) resets++;
                    String failure = row.path("failure").asString(null);
                    if (failure != null && !FAILURES.contains(failure)) failure = "UNCLASSIFIED";
                    points.add(
                            new Point(
                                    epoch,
                                    clock.valid() ? epoch + offset - hotStart : null,
                                    kernel,
                                    clock.valid() ? kernel + offset - hotStart : null,
                                    row.path("connectMs").asDouble(),
                                    failure,
                                    row.path("listenRxQueue").isIntegralNumber()
                                            ? row.path("listenRxQueue").asLong()
                                            : null,
                                    counters,
                                    row.path("sampleCostMs").asDouble()));
                } catch (tools.jackson.core.JacksonException | NumberFormatException badRecord) {
                    malformed++;
                }
            }
        }
        return new Report(clock.valid(), malformed, resets, points);
    }
}
