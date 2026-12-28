package com.example.voucherflow;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** Optional nanosecond breakdown immediately preceding the matched VF_CLAIM_ROUTE. */
final class ReceiptDiagnostics {
    private static final Pattern PREFIX = Pattern.compile("(?<!\\S)VF_RECEIPT_NS ((?:\\d+ ){13})$");
    private static final List<String> STAGES =
            List.of(
                    "ticketSign",
                    "responseBuild",
                    "beforeWrite",
                    "write",
                    "flush",
                    "betweenWrites",
                    "filterTail",
                    "sessionBeforeFlush",
                    "sessionAfterFlush");
    private final Group all = new Group();
    private final Group opening = new Group();
    private final Group later = new Group();
    private final Group slowest = new Group();

    record SessionTimes(long before, long after) {}

    SessionTimes add(String line, int routeOffset, long plannedOffsetMs, boolean inTail) {
        var prefix = PREFIX.matcher(line).region(0, routeOffset);
        if (!prefix.find()) return null;
        var fields = prefix.group(1).split(" ");
        var durations = new long[STAGES.size()];
        try {
            long total = 0;
            for (int i = 0; i < durations.length; i++) {
                durations[i] = Long.parseLong(fields[i]);
                total = Math.addExact(total, durations[i]);
            }
            if (total != Long.parseLong(fields[9])) return null;
            int writes = Integer.parseInt(fields[10]);
            int flushes = Integer.parseInt(fields[11]);
            int saves = Integer.parseInt(fields[12]);
            if (writes == 0) return null;
            var session =
                    SessionSaveDiagnostics.parse(
                            line, prefix.start(), durations[7], durations[8], saves);
            all.add(durations, total, writes, flushes, saves, session);
            if (plannedOffsetMs >= 0 && plannedOffsetMs < 10_000)
                opening.add(durations, total, writes, flushes, saves, session);
            if (plannedOffsetMs >= 10_000)
                later.add(durations, total, writes, flushes, saves, session);
            if (inTail) slowest.add(durations, total, writes, flushes, saves, session);
            return session == null ? null : new SessionTimes(durations[7], durations[8]);
        } catch (NumberFormatException | ArithmeticException ignored) {
            // Malformed optional data must not invalidate the original route trace.
            return null;
        }
    }

    Map<String, Object> summary(int accepted, int duplicates) {
        return Map.of(
                "all",
                all.summary(),
                "opening",
                opening.summary(),
                "later",
                later.summary(),
                "slowest",
                slowest.summary(),
                "complete",
                accepted > 0 && accepted == all.samples && duplicates == 0);
    }

    record Summary(
            int samples,
            Map<String, InboxBatchDiagnostics.Timings> stages,
            Map<String, Integer> longestStage,
            long writeCalls,
            long flushCalls,
            long sessionSaves,
            int requestsWithSessionSave,
            SessionSaveDiagnostics.Summary sessionOperations) {}

    private static final class Group {
        final Map<String, List<Long>> nanos = new LinkedHashMap<>();
        final Map<String, Integer> longestStage = new LinkedHashMap<>();
        final SessionSaveDiagnostics sessionOperations = new SessionSaveDiagnostics();
        int samples, requestsWithSessionSave;
        long writeCalls, flushCalls, sessionSaves;

        void add(
                long[] durations,
                long total,
                int writes,
                int flushes,
                int saves,
                SessionSaveDiagnostics.Sample session) {
            int longest = 0;
            for (int i = 0; i < durations.length; i++) {
                nanos.computeIfAbsent(STAGES.get(i), ignored -> new ArrayList<>())
                        .add(durations[i]);
                if (durations[i] > durations[longest]) longest = i;
            }
            nanos.computeIfAbsent("total", ignored -> new ArrayList<>()).add(total);
            longestStage.merge(STAGES.get(longest), 1, Integer::sum);
            samples++;
            writeCalls += writes;
            flushCalls += flushes;
            sessionSaves += saves;
            if (saves > 0) requestsWithSessionSave++;
            sessionOperations.add(session);
        }

        Summary summary() {
            var stages = new LinkedHashMap<String, InboxBatchDiagnostics.Timings>();
            nanos.forEach(
                    (name, values) -> stages.put(name, InboxBatchDiagnostics.Timings.of(values)));
            return new Summary(
                    samples,
                    stages,
                    longestStage,
                    writeCalls,
                    flushCalls,
                    sessionSaves,
                    requestsWithSessionSave,
                    sessionOperations.summary());
        }
    }
}
