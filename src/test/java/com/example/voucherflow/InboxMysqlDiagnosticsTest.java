package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class InboxMysqlDiagnosticsTest {
    private static final long MS = 1_000_000;
    private static final String BATCH =
            """
            VF_INBOX_BATCH 2 %d 1 ok 1 1 2 3 4 1000000 20000000 50000000 80000000 40000000 0 0 50 trace w-1 43 1000000 25000000 30000000 70000000 70000000 68a9cf20-56e1-3a6b-824e-d1458307ef79 take 10 1 20
            """;
    private final CommitClockEvidence.Bounds clock =
            new CommitClockEvidence.Bounds(true, "test", 3, 1, 1, 1, -1L, 1L);
    private final QueuedClaimLoadCheck.ClientClock client =
            new QueuedClaimLoadCheck.ClientClock(0, 1000 * MS);
    @TempDir Path dir;

    private List<InboxWriterDiagnostics.Attempt> attempts(String lines) throws IOException {
        var batch =
                InboxBatchDiagnostics.report(
                        Files.writeString(dir.resolve("batch.log"), lines), 2, 1000, clock);
        return ((InboxWriterDiagnostics.Report) batch.get("writerDiagnostics")).attempts();
    }

    private static Map<String, Object> session(int from, int to) {
        return Map.of(
                "sessionStartNanos",
                from * MS,
                "sessionEndNanos",
                to * MS,
                "sessions",
                List.of(Map.of("connectionId", 43)));
    }

    @Test
    void requiresFullContainmentIncludingClockUncertaintyAndQueryDuration() throws IOException {
        var report =
                InboxMysqlDiagnostics.report(
                        attempts(BATCH.formatted(1000)),
                        Map.of(
                                "mysqlSampleTimeline",
                                List.of(
                                        session(5, 12),
                                        session(39, 53),
                                        session(3, 8),
                                        session(36, 69),
                                        session(81, 84))),
                        client,
                        1000,
                        clock);
        assertThat(report.observations())
                .extracting(InboxMysqlDiagnostics.Observation::result)
                .containsExactly("INSERT", "JDBC_COMMIT", "POSSIBLE", "POSSIBLE", "POSSIBLE");
        assertThat(report.attemptsWithStageEvidence()).isOne();
        assertThat(report.sessionQueries()).isEqualTo(5);
    }

    @Test
    void keepsUnmatchedAndAmbiguousConnectionsSeparateFromWaitersAndBlockers() throws IOException {
        var entries = attempts(BATCH.formatted(1000) + BATCH.formatted(1081));
        var report =
                InboxMysqlDiagnostics.report(
                        entries,
                        Map.of(
                                "mysqlSampleTimeline",
                                List.of(
                                        Map.of("lockError", "unavailable"),
                                        session(79, 82),
                                        session(200, 222),
                                        Map.of(
                                                "lockRows",
                                                1,
                                                "lockStartNanos",
                                                4 * MS,
                                                "lockEndNanos",
                                                7 * MS)),
                                "lockSamples",
                                List.of(
                                        Map.of(
                                                "waitingConnectionId",
                                                43L,
                                                "blockingConnectionId",
                                                81L))),
                        client,
                        1000,
                        clock);
        assertThat(report.results())
                .containsEntry("SESSION/AMBIGUOUS", 1)
                .containsEntry("SESSION/OUTSIDE", 1)
                .containsEntry("WAITER/INSERT", 1)
                .containsEntry("BLOCKER/OTHER_CONNECTION", 1);
        assertThat(report.observations().getFirst().candidates()).containsExactly(0, 1);
        assertThat(report.unlinkedLockRows()).isZero();
        assertThat(report.lockQueries()).isOne();
    }

    @Test
    void retainsAllRollbacksOnTheSameConnectionBetweenDeadlockCounterReads() throws IOException {
        var entries =
                attempts(
                        (BATCH.formatted(1000) + BATCH.formatted(1150) + BATCH.formatted(1999))
                                        .replace(" ok ", " deadlock ")
                                + BATCH.formatted(1300));
        var cycle =
                new InnodbDeadlockEvidence.Report(
                        "2026-12-14 12:00:00",
                        2,
                        true,
                        List.of(
                                new InnodbDeadlockEvidence.Participant(
                                        1, 41L, "12", "INSERT", List.of(), List.of()),
                                new InnodbDeadlockEvidence.Participant(
                                        2, 43L, "13", "INSERT", List.of(), List.of())));
        var capture = new InboxDeadlockMonitor.Capture(0, 500 * MS, 2, cycle);
        var metrics =
                Map.<String, Object>of(
                        "deadlockEvidence",
                        new InboxDeadlockMonitor.Evidence(
                                2, 0, 0, 2, 1, 1, 1, 1.0, 1.0, List.of(capture)));
        var report = InboxMysqlDiagnostics.report(entries, metrics, client, 1000, clock);
        assertThat(report.victims().getFirst().candidates()).containsExactly(0, 1);
        assertThat(
                        InboxMysqlDiagnostics.report(
                                        entries,
                                        metrics,
                                        client,
                                        1000,
                                        new ClockDiagnostics().report("unavailable", 1000).bounds())
                                .victims())
                .isEmpty();
    }

    @Test
    void invalidCalibrationKeepsSourceCountsWithoutLinkingAnyAttempt() throws IOException {
        var report =
                InboxMysqlDiagnostics.report(
                        attempts(BATCH.formatted(1000)),
                        Map.of("mysqlSampleTimeline", List.of(session(40, 50))),
                        client,
                        1000,
                        new ClockDiagnostics().report("missing", 1000).bounds());
        assertThat(report.clockValid()).isFalse();
        assertThat(report.results()).containsEntry("SESSION/INVALID_CLOCK", 1);
        assertThat(report.observations().getFirst().candidates()).isEmpty();
        assertThat(report.attemptsWithStageEvidence()).isZero();
    }
}
