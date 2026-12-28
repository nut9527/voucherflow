package com.example.voucherflow;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** 会话保存的子项仅在两段都能与同一回执的耗时及次数核对时采纳。 */
final class SessionSaveDiagnostics {
    private static final List<String> OPERATIONS =
            List.of("acquire", "exists", "hashWrite", "expire", "script");
    private static final int WIDTH = 1 + 2 * OPERATIONS.size();
    private static final Pattern PREFIX =
            Pattern.compile("(?:^|\\s)VF_SESSION_NS ((?:\\d+ ){" + 2 * WIDTH + "})$");
    private final Group beforeFlush = new Group();
    private final Group afterFlush = new Group();
    private int samples;

    private record Phase(int saves, long[] nanos, int[] calls, long other) {}

    record Sample(Phase before, Phase after) {}

    record Summary(int samples, Breakdown beforeFlush, Breakdown afterFlush) {}

    record Breakdown(
            long saves,
            Map<String, Long> calls,
            Map<String, InboxBatchDiagnostics.Timings> stages,
            Map<String, Integer> longestStage) {}

    static Sample parse(String line, int receiptOffset, long beforeNs, long afterNs, int saves) {
        var match = PREFIX.matcher(line).region(0, receiptOffset);
        if (!match.find()) return null;
        try {
            String[] fields = match.group(1).split(" ");
            var before = phase(fields, 0, beforeNs);
            var after = phase(fields, WIDTH, afterNs);
            if (before == null || after == null || (long) before.saves + after.saves != saves)
                return null;
            return new Sample(before, after);
        } catch (NumberFormatException ignored) {
            return null;
        }
    }

    private static Phase phase(String[] fields, int start, long remaining) {
        int saves = Integer.parseInt(fields[start]);
        if (saves == 0 && remaining != 0) return null;
        long[] nanos = new long[OPERATIONS.size()];
        int[] calls = new int[OPERATIONS.size()];
        for (int i = 0; i < OPERATIONS.size(); i++) {
            nanos[i] = Long.parseLong(fields[start + 1 + i]);
            calls[i] = Integer.parseInt(fields[start + 1 + OPERATIONS.size() + i]);
            if (nanos[i] > remaining
                    || (calls[i] == 0 && nanos[i] != 0)
                    || (saves == 0 && calls[i] != 0)) return null;
            remaining -= nanos[i];
        }
        return new Phase(saves, nanos, calls, remaining);
    }

    void add(Sample sample) {
        if (sample == null) return;
        samples++;
        beforeFlush.add(sample.before);
        afterFlush.add(sample.after);
    }

    Summary summary() {
        return new Summary(samples, beforeFlush.summary(), afterFlush.summary());
    }

    private static final class Group {
        private final Map<String, Long> calls = new LinkedHashMap<>();
        private final Map<String, List<Long>> nanos = new LinkedHashMap<>();
        private final Map<String, Integer> longestStage = new LinkedHashMap<>();
        private long saves;

        Group() {
            for (String name : OPERATIONS) {
                calls.put(name, 0L);
                nanos.put(name, new ArrayList<>());
            }
            nanos.put("other", new ArrayList<>());
        }

        void add(Phase phase) {
            if (phase.saves == 0) return;
            saves += phase.saves;
            int longest = -1;
            for (int i = 0; i < OPERATIONS.size(); i++) {
                if (phase.calls[i] == 0) continue;
                String name = OPERATIONS.get(i);
                calls.merge(name, (long) phase.calls[i], Long::sum);
                nanos.get(name).add(phase.nanos[i]);
                if (longest < 0 || phase.nanos[i] > phase.nanos[longest]) longest = i;
            }
            nanos.get("other").add(phase.other);
            String name =
                    longest < 0 || phase.other > phase.nanos[longest]
                            ? "other"
                            : OPERATIONS.get(longest);
            longestStage.merge(name, 1, Integer::sum);
        }

        Breakdown summary() {
            var stages = new LinkedHashMap<String, InboxBatchDiagnostics.Timings>();
            nanos.forEach(
                    (name, values) -> stages.put(name, InboxBatchDiagnostics.Timings.of(values)));
            return new Breakdown(saves, calls, stages, longestStage);
        }
    }
}
