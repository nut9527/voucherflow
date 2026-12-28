package com.example.voucherflow;

import com.example.voucherflow.InboxBatchDiagnostics.SlowBatch;
import com.example.voucherflow.InboxBatchDiagnostics.Stage;
import com.example.voucherflow.InboxBatchDiagnostics.Timings;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;

/** 事务按每次尝试计，首笔出队按同一写线程的取批时刻去重。只保留诊断所需的字段。 */
final class InboxWriterDiagnostics {
    private InboxWriterDiagnostics() {}

    private static final Pattern PREVIOUS =
            Pattern.compile("VF_PREV_BATCH_NS (-?\\d+) (-?\\d+) (-?\\d+) $");

    record PreviousLog(long startNanos, long from, long to) {}

    record Attempt(
            long sourceEpochMs,
            Long relativeMs,
            String writer,
            Long connectionId,
            int attempt,
            String outcome,
            int rows,
            Long takenNanos,
            Long depth,
            Long startNanos,
            long totalNanos,
            Stage insert,
            Stage jdbcCommit,
            PreviousLog previousLog) {}

    record Duration(int samples, Double p95Ms, double cumulativeMs) {}

    record Summary(
            int attempts,
            int rows,
            int retries,
            Map<Integer, Integer> batchSizes,
            int takes,
            Timings takeInterval,
            int depthSamples,
            Long depthP50,
            Long depthMax,
            Duration insert,
            Duration jdbcCommit,
            Duration total,
            Duration batchLog,
            Duration endToTake,
            Duration endToTakeExcludingLog) {}

    record Window(Summary totals, Map<String, Summary> writers) {}

    record Report(List<Attempt> attempts, Window all, Window opening, Window steady) {}

    static Attempt attempt(
            SlowBatch batch, Long taken, Long depth, Long start, String line, int offset) {
        var previous = PREVIOUS.matcher(line).region(0, offset);
        var log =
                previous.find()
                        ? new PreviousLog(
                                Long.parseLong(previous.group(1)),
                                Long.parseLong(previous.group(2)),
                                Long.parseLong(previous.group(3)))
                        : null;
        Long relative =
                batch.earliestStartMs() == null
                        ? null
                        : Math.floorDiv(batch.earliestStartMs() + batch.latestStartMs(), 2L);
        return new Attempt(
                batch.sourceEpochMs(),
                relative,
                batch.writer(),
                batch.connectionId(),
                batch.attempt(),
                batch.outcome(),
                batch.rows(),
                taken,
                depth,
                start,
                batch.totalNanos(),
                batch.stages().get("insert"),
                batch.stages().get("jdbcCommit"),
                log);
    }

    static Report report(List<Attempt> attempts, boolean valid) {
        return new Report(
                attempts,
                window(attempts),
                valid ? phase(attempts, 0) : null,
                valid ? phase(attempts, 30_000) : null);
    }

    private static Window phase(List<Attempt> attempts, long from) {
        return window(
                attempts.stream()
                        .filter(a -> a.relativeMs >= from && a.relativeMs < from + 10_000)
                        .toList());
    }

    private static Window window(List<Attempt> attempts) {
        var totals = new Group();
        var byWriter = new TreeMap<String, Group>();
        for (var a : attempts) {
            var group =
                    byWriter.computeIfAbsent(
                            a.writer == null ? "unknown" : a.writer, ignored -> new Group());
            group.pair(a, totals);
            group.add(a);
            totals.add(a);
            if (a.attempt == 1
                    && a.writer != null
                    && a.takenNanos != null
                    && group.taken.add(a.takenNanos)) {
                if (a.depth != null) {
                    group.depths.add(a.depth);
                    totals.depths.add(a.depth);
                }
            }
        }
        var writers = new TreeMap<String, Summary>();
        // 只用窗口内同一线程的相邻取批，避免把跨窗口间隔或不同线程的时间差混入合计。
        int takes = 0;
        for (var entry : byWriter.entrySet()) {
            var group = entry.getValue();
            Long previous = null;
            for (long nanos : group.taken) {
                if (previous != null) group.intervals.add(nanos - previous);
                previous = nanos;
            }
            takes += group.taken.size();
            totals.intervals.addAll(group.intervals);
            writers.put(entry.getKey(), group.summary(group.taken.size()));
        }
        return new Window(totals.summary(takes), writers);
    }

    private static final class Group {
        int attempts, rows, retries;
        final Map<Integer, Integer> sizes = new TreeMap<>();
        final TreeSet<Long> taken = new TreeSet<>();
        final List<Long> intervals = new ArrayList<>(), depths = new ArrayList<>();
        final List<Long> inserts = new ArrayList<>(),
                commits = new ArrayList<>(),
                totals = new ArrayList<>();
        final List<Long> output = new ArrayList<>(),
                gaps = new ArrayList<>(),
                remaining = new ArrayList<>();
        Attempt previous;

        // 只比较同一写线程已成功提交、下一次重新取批且两段均在窗口内的记录。
        void pair(Attempt current, Group all) {
            var before = previous;
            previous = current;
            var log = current.previousLog;
            if (before == null
                    || log == null
                    || before.startNanos == null
                    || before.startNanos != log.startNanos
                    || current.writer == null
                    || current.attempt != 1
                    || current.takenNanos == null
                    || before.attempt != 1
                    || !"ok".equals(before.outcome)) return;
            long end = before.startNanos + before.totalNanos;
            if (end > log.from || log.from > log.to || log.to > current.takenNanos) return;
            long gap = current.takenNanos - end;
            long cost = log.to - log.from;
            for (var group : List.of(this, all)) {
                group.output.add(cost);
                group.gaps.add(gap);
                group.remaining.add(gap - cost);
            }
        }

        void add(Attempt a) {
            attempts++;
            rows += a.rows;
            if (a.attempt == 2) retries++;
            sizes.merge(a.rows, 1, Integer::sum);
            if (a.totalNanos >= 0) totals.add(a.totalNanos);
            addStage(inserts, a.insert, a.totalNanos);
            addStage(commits, a.jdbcCommit, a.totalNanos);
        }

        private static void addStage(List<Long> samples, Stage s, long total) {
            if (s != null
                    && s.startNanos() >= 0
                    && s.endNanos() >= s.startNanos()
                    && s.endNanos() <= total) samples.add(s.endNanos() - s.startNanos());
        }

        private static Duration duration(List<Long> values) {
            return new Duration(
                    values.size(),
                    Timings.of(values).p95Ms(),
                    values.stream().mapToLong(Long::longValue).sum() / 1_000_000.0);
        }

        Summary summary(int takes) {
            depths.sort(Long::compare);
            return new Summary(
                    attempts,
                    rows,
                    retries,
                    sizes,
                    takes,
                    Timings.of(intervals),
                    depths.size(),
                    depths.isEmpty() ? null : depths.get((depths.size() - 1) / 2),
                    depths.isEmpty() ? null : depths.getLast(),
                    duration(inserts),
                    duration(commits),
                    duration(totals),
                    duration(output),
                    duration(gaps),
                    duration(remaining));
        }
    }
}
