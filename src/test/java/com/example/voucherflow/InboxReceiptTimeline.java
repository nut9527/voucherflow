package com.example.voucherflow;

import com.example.voucherflow.InboxBatchDiagnostics.Timings;
import com.example.voucherflow.queue.ClaimCommand;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

/** 只在同一入口进程内，用领取号和真实 JDBC 提交返回时刻精确关联。报告不输出用户或领取号。 */
final class InboxReceiptTimeline {
    private static final Pattern HTTP =
            Pattern.compile(
                    "(?:VF_SIGNAL_NS (-?\\d+) (-?\\d+) (-?\\d+) )?VF_INBOX_HTTP ((?:-?\\d+ ){12})");
    private final long campaign, windowStart;
    private final Map<Long, QueuedClaimLoadCheck.Sample> sent = new HashMap<>();
    private final Map<Long, Trace> routes = new HashMap<>();
    private final HashSet<Long> duplicates = new HashSet<>();
    private final Map<Key, Integer> batches = new HashMap<>();
    private final Map<Integer, String> writers = new HashMap<>();

    private record Key(String claim, long commit) {}

    private record Trace(
            long renewStart,
            long renewEnd,
            long commit,
            long notifyAt,
            long resume,
            long hashStart,
            long dispatch,
            long callback,
            long hashEnd,
            boolean timeout,
            long flushStart,
            long flushEnd,
            long logStart,
            long logEnd,
            long controller) {}

    InboxReceiptTimeline(
            long campaign, List<QueuedClaimLoadCheck.Sample> requests, long windowStart) {
        this.campaign = campaign;
        this.windowStart = windowStart;
        for (var r : requests) if (r.startedMs() != 0) sent.put(r.user(), r);
    }

    void route(String line) {
        if (!line.contains("VF_INBOX_HTTP ")) return;
        var route = QueuedIngressDiagnostics.ROUTE.matcher(line);
        if (!route.find() || Long.parseLong(route.group(1)) != campaign) return;
        long user = Long.parseLong(route.group(2));
        if (!sent.containsKey(user)) return;
        var http = HTTP.matcher(line);
        if (!http.find()) return;
        var t = Arrays.stream(http.group(4).split(" ")).mapToLong(Long::parseLong).toArray();
        boolean signal = http.group(1) != null;
        var trace =
                new Trace(
                        t[0],
                        t[1],
                        t[2],
                        t[3],
                        t[4],
                        t[5],
                        t[6],
                        t[7],
                        t[8],
                        t[9] == 1,
                        t[10],
                        t[11],
                        signal ? Long.parseLong(http.group(1)) : 0,
                        signal ? Long.parseLong(http.group(2)) : 0,
                        signal ? Long.parseLong(http.group(3)) : 0);
        if (routes.put(user, trace) != null) duplicates.add(user);
    }

    void batch(int index, InboxWriterDiagnostics.Attempt attempt, List<String> claims) {
        if (!"ok".equals(attempt.outcome())
                || attempt.startNanos() == null
                || attempt.jdbcCommit() == null) return;
        long commit = attempt.startNanos() + attempt.jdbcCommit().endNanos();
        writers.put(index, attempt.writer());
        for (String claim : claims) batches.merge(new Key(claim, commit), index, (a, b) -> -1);
    }

    record Summary(int requests, int hashTimeouts, Map<String, Timings> stages) {}

    record Batch(int attemptIndex, Summary acknowledged, Summary missing) {}

    record Report(
            int accepted,
            int acceptedUnpaired,
            int duplicates,
            int unmatchedCommits,
            int pairedBatches,
            Summary opening,
            Summary later,
            Summary missing,
            List<Batch> affectedBatches,
            Summary steady,
            Map<String, Summary> openingWriters,
            Map<String, Summary> steadyWriters) {}

    private static Map<String, Summary> summaries(Map<String, Group> groups) {
        var results = new TreeMap<String, Summary>();
        groups.forEach((k, g) -> results.put(k, g.summary()));
        return results;
    }

    Report report() {
        var opening = new Group();
        var later = new Group();
        var steady = new Group();
        var openingWriters = new TreeMap<String, Group>();
        var steadyWriters = new TreeMap<String, Group>();
        var missing = new Group();
        var paired = new TreeMap<Integer, List<Long>>();
        int unmatched = 0;
        for (var r : sent.values()) {
            var t = routes.get(r.user());
            if (t == null || t.commit == 0 || duplicates.contains(r.user())) continue;
            var key = new Key(ClaimCommand.idFor(campaign, r.user()).toString(), t.commit);
            int index = batches.getOrDefault(key, -1);
            if (index < 0 || t.notifyAt < t.commit || t.resume < t.notifyAt) {
                unmatched++;
                continue;
            }
            paired.computeIfAbsent(index, ignored -> new ArrayList<>()).add(r.user());
            if (!r.valid()) {
                missing.add(t);
                continue;
            }
            long ms = r.plannedMs() - windowStart;
            if (ms < 10_000) opening.add(t);
            else later.add(t);
            boolean inSteady = ms >= 30_000 && ms < 40_000;
            if (inSteady) steady.add(t);
            String writer = writers.get(index);
            if (writer != null && (ms < 10_000 || inSteady))
                (inSteady ? steadyWriters : openingWriters)
                        .computeIfAbsent(writer, ignored -> new Group())
                        .add(t);
        }
        var affected = new ArrayList<Batch>();
        paired.forEach(
                (index, users) -> {
                    if (users.stream().allMatch(u -> sent.get(u).valid())) return;
                    var ok = new Group();
                    var failed = new Group();
                    for (long u : users) (sent.get(u).valid() ? ok : failed).add(routes.get(u));
                    affected.add(new Batch(index, ok.summary(), failed.summary()));
                });
        int accepted =
                (int) sent.values().stream().filter(QueuedClaimLoadCheck.Sample::valid).count();
        return new Report(
                accepted,
                accepted - opening.count - later.count,
                duplicates.size(),
                unmatched,
                paired.size(),
                opening.summary(),
                later.summary(),
                missing.summary(),
                affected,
                steady.summary(),
                summaries(openingWriters),
                summaries(steadyWriters));
    }

    private static final class Group {
        final Map<String, List<Long>> stages = new LinkedHashMap<>();
        int count, timeouts;

        void add(Trace t) {
            count++;
            if (t.timeout) timeouts++;
            duration("renew", t.renewStart, t.renewEnd);
            duration("commitToNotify", t.commit, t.notifyAt);
            duration("notifyToResume", t.notifyAt, t.resume);
            if (t.resume <= t.logStart && t.logStart <= t.logEnd && t.logEnd <= t.controller) {
                duration("signalLog", t.logStart, t.logEnd);
                duration("resumeToController", t.resume, t.controller);
                duration("logToController", t.logEnd, t.controller);
                duration("controllerToFlush", t.controller, t.flushStart);
            }
            duration("resumeToHash", t.resume, t.hashStart);
            duration("hashToDispatch", t.hashStart, t.dispatch);
            duration("dispatchToCallback", t.dispatch, t.callback);
            duration("callbackToReturn", t.callback, t.hashEnd);
            duration("hash", t.hashStart, t.hashEnd);
            duration("resumeToFlush", t.resume, t.flushStart);
            duration("flush", t.flushStart, t.flushEnd);
            duration("commitToFlushed", t.commit, t.flushEnd);
        }

        void duration(String stage, long from, long to) {
            if (from != 0 && to != 0 && to >= from)
                stages.computeIfAbsent(stage, ignored -> new ArrayList<>()).add(to - from);
        }

        Summary summary() {
            var times = new LinkedHashMap<String, Timings>();
            stages.forEach((name, values) -> times.put(name, Timings.of(values)));
            return new Summary(count, timeouts, times);
        }
    }
}
