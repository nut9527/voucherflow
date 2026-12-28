package com.example.voucherflow;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** 批次按事务尝试计数，入口排队按首次尝试的每笔申请计时。 */
final class InboxBatchDiagnostics {
    private static final long SLOW_NANOS = 500_000_000L;
    private static final List<String> STAGES =
            List.of(
                    "begin",
                    "existing",
                    "campaign",
                    "lockSlots",
                    "occupy",
                    "insert",
                    "finish",
                    "total");
    private static final List<String> FINISH_STAGES =
            List.of("jdbcCommit", "restoreAutoCommit", "connectionClose", "finishOther");
    private static final Pattern TRACE =
            Pattern.compile(
                    "VF_INBOX_BATCH (\\d+) (\\d+) ([12]) (ok|duplicate|deadlock|error) ([1-9]\\d*)"
                            + " (-1|\\d+)".repeat(STAGES.size())
                            + "(?: (?<jdbcCommit>-1|\\d+) (?<restoreAutoCommit>-1|\\d+) (?<connectionClose>-1|\\d+))?"
                            + " (?<waits>\\d+(?:,\\d+)*)"
                            + "(?: trace (?<writer>\\S+) (?<connection>-1|\\d+) (?<occupyStart>-1|\\d+)"
                            + " (?<finishStart>-1|\\d+) (?<commitStart>-1|\\d+) (?<restoreStart>-1|\\d+)"
                            + " (?<closeStart>-1|\\d+) (?<claims>[a-f0-9-]{36}(?:,[a-f0-9-]{36})*)"
                            + "(?: take (?<taken>-?\\d+) (?<depth>-1|\\d+) (?<started>-?\\d+))?)?$");

    private InboxBatchDiagnostics() {}

    record Timings(int samples, Double p50Ms, Double p95Ms, Double p99Ms) {
        static Timings of(List<Long> nanos) {
            if (nanos.isEmpty()) return new Timings(0, null, null, null);
            nanos.sort(Long::compare);
            return new Timings(nanos.size(), ms(nanos, 50), ms(nanos, 95), ms(nanos, 99));
        }

        private static double ms(List<Long> nanos, int percent) {
            return nanos.get(Math.ceilDiv(nanos.size() * percent, 100) - 1) / 1_000_000.0;
        }
    }

    record Summary(
            int attempts,
            int attemptedRows,
            int retries,
            int retriedRows,
            int failedRetries,
            Map<String, Integer> outcomes,
            Map<Integer, Integer> batchSizes,
            Map<Integer, Integer> successfulBatchSizes,
            int successfulRows,
            Timings queue,
            Map<String, Timings> stages) {
        boolean finishBreakdownComplete() {
            int successful = outcomes.get("ok");
            return successful > 0 && stages.get("finishOther").samples() == successful;
        }
    }

    static Map<String, Object> report(
            Path log, long campaignId, long windowStartMs, CommitClockEvidence.Bounds clock)
            throws IOException {
        return report(log, campaignId, windowStartMs, clock, null);
    }

    static Map<String, Object> report(
            Path log,
            long campaignId,
            long windowStartMs,
            CommitClockEvidence.Bounds clock,
            InboxTimeoutDiagnostics timeouts)
            throws IOException {
        return report(log, campaignId, windowStartMs, clock, timeouts, null);
    }

    static Map<String, Object> report(
            Path log,
            long campaignId,
            long windowStartMs,
            CommitClockEvidence.Bounds clock,
            InboxTimeoutDiagnostics timeouts,
            InboxReceiptTimeline timeline)
            throws IOException {
        var all = new Group();
        var opening = new Group();
        var slow = new ArrayList<SlowBatch>();
        var attempts = new ArrayList<InboxWriterDiagnostics.Attempt>();
        int traced = 0, withConnection = 0;
        boolean batchedOutput = false;
        String campaign = Long.toString(campaignId);
        try (var reader = Files.newBufferedReader(log, StandardCharsets.ISO_8859_1)) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.equals("VF_INGRESS_LOG_BATCHED")) batchedOutput = true;
                if (timeouts != null) timeouts.accept(line);
                if (timeline != null) timeline.route(line);
                var m = TRACE.matcher(line);
                if (!m.find() || !campaign.equals(m.group(1))) continue;
                var delays = m.group("waits").split(",");
                if (delays.length != Integer.parseInt(m.group(5))) continue;
                long start = Long.parseLong(m.group(2));
                long total = Long.parseLong(m.group(13));
                List<String> claims = List.of();
                if (m.group("claims") != null) {
                    claims = List.of(m.group("claims").split(","));
                    if (claims.size() != delays.length) continue;
                    traced++;
                    if (Long.parseLong(m.group("connection")) > 0) withConnection++;
                    if (timeouts != null)
                        timeouts.batch(
                                claims, start, total, Integer.parseInt(m.group(3)), m.group(4));
                }
                var batch = slowBatch(m, start, total, claims, delays, windowStartMs, clock);
                if (total >= SLOW_NANOS) slow.add(batch);
                attempts.add(
                        InboxWriterDiagnostics.attempt(
                                batch,
                                reading(m, "taken"),
                                reading(m, "depth"),
                                reading(m, "started"),
                                line,
                                m.start()));
                if (timeline != null)
                    timeline.batch(attempts.size() - 1, attempts.getLast(), claims);
                all.add(m, delays);
                if (clock.valid()) {
                    long midpoint = Math.floorDiv(clock.earliest(start) + clock.latest(start), 2L);
                    if (midpoint >= windowStartMs && midpoint < windowStartMs + 10_000)
                        opening.add(m, delays);
                }
            }
        }
        var report = new LinkedHashMap<String, Object>();
        report.put("all", all.summary());
        report.put("batchedOutput", batchedOutput);
        report.put("clockValid", clock.valid());
        if (clock.valid()) report.put("opening", opening.summary());
        report.put("tracedAttempts", traced);
        report.put("attemptsWithConnectionId", withConnection);
        report.put("slowThresholdMs", SLOW_NANOS / 1_000_000);
        slow.sort(java.util.Comparator.comparingLong(SlowBatch::sourceEpochMs));
        report.put("slowBatches", slow);
        report.put("writerDiagnostics", InboxWriterDiagnostics.report(attempts, clock.valid()));
        if (timeline != null) report.put("receipts", timeline.report());
        return report;
    }

    private static Long reading(Matcher m, String field) {
        String value = m.group(field);
        return value == null || value.equals("-1") ? null : Long.valueOf(value);
    }

    // 阶段偏移使用批次内单调时钟；只有校时有效才提供相对热门窗口的起点上下界。
    record Stage(long startNanos, long endNanos) {}

    record SlowBatch(
            long sourceEpochMs,
            Long earliestStartMs,
            Long latestStartMs,
            int attempt,
            String outcome,
            String writer,
            Long connectionId,
            int rows,
            List<String> claimIds,
            List<Long> queueNanos,
            long totalNanos,
            Map<String, Stage> stages) {}

    private static SlowBatch slowBatch(
            Matcher m,
            long start,
            long total,
            List<String> claims,
            String[] delays,
            long windowStartMs,
            CommitClockEvidence.Bounds clock) {
        var stages = new LinkedHashMap<String, Stage>();
        long offset = 0;
        for (int i = 0; i < 4; i++) {
            long duration = Long.parseLong(m.group(6 + i));
            if (duration < 0) break;
            stages.put(STAGES.get(i), new Stage(offset, offset + duration));
            offset += duration;
        }
        Long connection = null;
        if (m.group("writer") != null) {
            long id = Long.parseLong(m.group("connection"));
            if (id > 0) connection = id;
            addStage(stages, "occupy", m.group("occupyStart"), m.group(10));
            var occupy = stages.get("occupy");
            if (occupy != null)
                addStage(stages, "insert", Long.toString(occupy.endNanos), m.group(11));
            addStage(stages, "finish", m.group("finishStart"), m.group(12));
            addStage(stages, "jdbcCommit", m.group("commitStart"), m.group("jdbcCommit"));
            addStage(
                    stages,
                    "restoreAutoCommit",
                    m.group("restoreStart"),
                    m.group("restoreAutoCommit"));
            addStage(stages, "connectionClose", m.group("closeStart"), m.group("connectionClose"));
        }
        return new SlowBatch(
                start,
                clock.valid() ? clock.earliest(start) - windowStartMs : null,
                clock.valid() ? clock.latest(start) - windowStartMs : null,
                Integer.parseInt(m.group(3)),
                m.group(4),
                m.group("writer"),
                connection,
                delays.length,
                claims,
                java.util.Arrays.stream(delays).map(Long::valueOf).toList(),
                total,
                stages);
    }

    private static void addStage(
            Map<String, Stage> stages, String stage, String offset, String duration) {
        if (duration == null || offset.equals("-1") || duration.equals("-1")) return;
        long from = Long.parseLong(offset);
        stages.put(stage, new Stage(from, from + Long.parseLong(duration)));
    }

    private static final class Group {
        private final Map<String, Integer> outcomes =
                new TreeMap<>(Map.of("ok", 0, "duplicate", 0, "deadlock", 0, "error", 0));
        private final Map<Integer, Integer> sizes = new TreeMap<>();
        private final Map<Integer, Integer> successfulSizes = new TreeMap<>();
        private final List<Long> queue = new ArrayList<>();
        private final Map<String, List<Long>> stages = new LinkedHashMap<>();
        private int attempts, attemptedRows, retries, retriedRows, failedRetries, successfulRows;

        Group() {
            STAGES.forEach(stage -> stages.put(stage, new ArrayList<>()));
            FINISH_STAGES.forEach(stage -> stages.put(stage, new ArrayList<>()));
        }

        void add(Matcher m, String[] delays) {
            String outcome = m.group(4);
            int rows = delays.length;
            attempts++;
            attemptedRows += rows;
            sizes.merge(rows, 1, Integer::sum);
            outcomes.merge(outcome, 1, Integer::sum);
            if (m.group(3).equals("2")) {
                retries++;
                retriedRows += rows;
                if (!outcome.equals("ok")) failedRetries++;
            } else {
                for (String delay : delays) queue.add(Long.parseLong(delay));
            }
            if (!outcome.equals("ok")) return;
            successfulRows += rows;
            successfulSizes.merge(rows, 1, Integer::sum);
            int field = 6;
            long finish = -1;
            for (String stage : STAGES) {
                long duration = Long.parseLong(m.group(field++));
                if (duration >= 0) stages.get(stage).add(duration);
                if (stage.equals("finish")) finish = duration;
            }
            // 旧日志不含这三列。四项只使用同一组完整样本，逐批计算余量后再求分位数。
            if (m.group("jdbcCommit") == null) return;
            long commit = Long.parseLong(m.group("jdbcCommit"));
            long restore = Long.parseLong(m.group("restoreAutoCommit"));
            long close = Long.parseLong(m.group("connectionClose"));
            if (commit < 0
                    || restore < 0
                    || close < 0
                    || commit > finish
                    || restore > finish - commit
                    || close > finish - commit - restore) return;
            stages.get("jdbcCommit").add(commit);
            stages.get("restoreAutoCommit").add(restore);
            stages.get("connectionClose").add(close);
            stages.get("finishOther").add(finish - commit - restore - close);
        }

        Summary summary() {
            var timings = new LinkedHashMap<String, Timings>();
            stages.forEach((name, samples) -> timings.put(name, Timings.of(samples)));
            return new Summary(
                    attempts,
                    attemptedRows,
                    retries,
                    retriedRows,
                    failedRetries,
                    outcomes,
                    sizes,
                    successfulSizes,
                    successfulRows,
                    Timings.of(queue),
                    timings);
        }
    }
}
