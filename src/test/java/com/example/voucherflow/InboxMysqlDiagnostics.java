package com.example.voucherflow;

import com.example.voucherflow.InboxBatchDiagnostics.Stage;
import com.example.voucherflow.InboxWriterDiagnostics.Attempt;
import com.example.voucherflow.QueuedClaimLoadCheck.ClientClock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Correlate snapshots with the same physical connection, retaining all plausible borrowers. */
final class InboxMysqlDiagnostics {
    private static final long MS = 1_000_000L;
    private final List<Attempt> attempts;
    private final Map<Long, List<Integer>> connections = new HashMap<>();
    private final CommitClockEvidence.Bounds clock;
    private final List<Observation> observations = new ArrayList<>();

    // Indices refer to writerDiagnostics.attempts, mysqlSampleTimeline and the original
    // session/lock rows.
    record Observation(
            int tick,
            String source,
            int row,
            long relativeMs,
            String result,
            List<Integer> candidates) {}

    record Victim(int capture, List<Integer> candidates) {}

    record Report(
            boolean clockValid,
            int ticks,
            int sessionQueries,
            int lockQueries,
            int attempts,
            int withoutConnection,
            int attemptsWithStageEvidence,
            int unlinkedLockRows,
            Map<String, Integer> results,
            List<Observation> observations,
            List<Victim> victims) {}

    private InboxMysqlDiagnostics(List<Attempt> attempts, CommitClockEvidence.Bounds clock) {
        this.attempts = attempts;
        this.clock = clock;
        for (int i = 0; i < attempts.size(); i++) {
            Long id = attempts.get(i).connectionId();
            if (id != null) connections.computeIfAbsent(id, ignored -> new ArrayList<>()).add(i);
        }
    }

    static Report report(
            List<Attempt> attempts,
            Map<String, Object> diagnostics,
            ClientClock client,
            long hotStartMs,
            CommitClockEvidence.Bounds clock) {
        var d = new InboxMysqlDiagnostics(attempts, clock);
        var ticks = (List<?>) diagnostics.getOrDefault("mysqlSampleTimeline", List.of());
        var locks = (List<?>) diagnostics.getOrDefault("lockSamples", List.of());
        int lockRow = 0, sessionQueries = 0, lockQueries = 0;
        for (int i = 0; i < ticks.size(); i++) {
            var tick = (Map<?, ?>) ticks.get(i);
            if (tick.get("sessions") instanceof List<?> sessions) {
                sessionQueries++;
                var window = Window.from(tick, "session", client, hotStartMs);
                for (int j = 0; j < sessions.size(); j++)
                    d.add(
                            i,
                            "SESSION",
                            j,
                            ((Map<?, ?>) sessions.get(j)).get("connectionId"),
                            window);
            }
            if (tick.get("lockRows") instanceof Number count) {
                lockQueries++;
                var window = Window.from(tick, "lock", client, hotStartMs);
                for (int j = 0; j < count.intValue() && lockRow < locks.size(); j++, lockRow++) {
                    var lock = (Map<?, ?>) locks.get(lockRow);
                    d.add(i, "WAITER", lockRow, lock.get("waitingConnectionId"), window);
                    d.add(i, "BLOCKER", lockRow, lock.get("blockingConnectionId"), window);
                }
            }
        }
        var results = new TreeMap<String, Integer>();
        var confirmed = new HashSet<Integer>();
        for (var o : d.observations) {
            results.merge(o.source + "/" + o.result, 1, Integer::sum);
            if (o.result.equals("INSERT") || o.result.equals("JDBC_COMMIT"))
                confirmed.add(o.candidates.getFirst());
        }
        int missing = (int) attempts.stream().filter(a -> a.connectionId() == null).count();
        var victims = new ArrayList<Victim>();
        if (clock.valid()
                && diagnostics.get("deadlockEvidence")
                        instanceof InboxDeadlockMonitor.Evidence evidence) {
            for (int i = 0; i < evidence.captures().size(); i++) {
                var capture = evidence.captures().get(i);
                if (capture.cycle().complete())
                    victims.add(new Victim(i, d.victims(capture, client)));
            }
        }
        return new Report(
                clock.valid(),
                ticks.size(),
                sessionQueries,
                lockQueries,
                attempts.size(),
                missing,
                confirmed.size(),
                locks.size() - lockRow,
                results,
                d.observations,
                victims);
    }

    // A counter increase can include more than one rollback. Never select the nearest timestamp by
    // default.
    private List<Integer> victims(InboxDeadlockMonitor.Capture capture, ClientClock client) {
        var cycle = capture.cycle();
        var victim = cycle.participants().get(cycle.victim() - 1);
        long from = client.epochNanos(capture.previousPollNanos());
        long through = client.epochNanos(capture.observedNanos());
        return connections.getOrDefault(victim.connectionId(), List.of()).stream()
                .filter(
                        i -> {
                            var a = attempts.get(i);
                            return "deadlock".equals(a.outcome())
                                    && clock.earliest(a.sourceEpochMs()) * MS <= through
                                    && clock.latest(a.sourceEpochMs()) * MS + a.totalNanos()
                                            >= from;
                        })
                .toList();
    }

    private record Window(long before, long after, long relativeMs) {
        static Window from(Map<?, ?> tick, String prefix, ClientClock client, long hotStartMs) {
            long before = client.epochNanos(((Number) tick.get(prefix + "StartNanos")).longValue());
            long after = client.epochNanos(((Number) tick.get(prefix + "EndNanos")).longValue());
            return new Window(before, after, Math.floorDiv(before, MS) - hotStartMs);
        }
    }

    private void add(int tick, String source, int row, Object id, Window window) {
        var indices =
                id instanceof Number connection ? connections.get(connection.longValue()) : null;
        var candidates = new ArrayList<Integer>();
        String result;
        if (id == null) result = "NO_CONNECTION";
        else if (indices == null) result = "OTHER_CONNECTION";
        else if (!clock.valid()) result = "INVALID_CLOCK";
        else {
            result = "OUTSIDE";
            for (int index : indices) {
                Attempt a = attempts.get(index);
                // Include pool acquisition and the whole snapshot query. Only label a stage if even
                // the
                // widest clock bounds place the entire observation inside that single stage.
                long min = window.before - clock.latest(a.sourceEpochMs()) * MS;
                long max = window.after - clock.earliest(a.sourceEpochMs()) * MS;
                if (max < 0 || min >= a.totalNanos()) continue;
                candidates.add(index);
                if (candidates.size() > 1) result = "AMBIGUOUS";
                else if (inside(a.insert(), min, max)) result = "INSERT";
                else if (inside(a.jdbcCommit(), min, max)) result = "JDBC_COMMIT";
                else result = "POSSIBLE";
            }
        }
        observations.add(new Observation(tick, source, row, window.relativeMs, result, candidates));
    }

    private static boolean inside(Stage stage, long min, long max) {
        return stage != null && min >= stage.startNanos() && max < stage.endNanos();
    }
}
