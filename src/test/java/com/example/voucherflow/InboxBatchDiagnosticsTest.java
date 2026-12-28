package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class InboxBatchDiagnosticsTest {
    @Test
    void alignsSlowAttemptsWithThePhysicalConnectionAndClaimOrder(@TempDir Path dir)
            throws IOException {
        String first = "68a9cf20-56e1-3a6b-824e-d1458307ef79";
        String second = "657b4786-5a04-3c98-a839-e149ce732fad";
        var log =
                Files.writeString(
                        dir.resolve("hot.log"),
                        """
                VF_INBOX_BATCH 2 17000 2 ok 2 1 2 3 4 5 6 499999950 500000000 499999900 2 3 100,20 trace w-3 43 20 50 60 499999970 499999980 %s,%s
                VF_INBOX_BATCH 2 16000 1 deadlock 1 1 2 3 4 5 -1 -1 600000000 -1 3 4 22 trace w-3 -1 20 -1 -1 599999980 599999990 %s
                VF_INBOX_BATCH 2 17000 1 ok 1 1 2 3 4 5 6 30 499999999 7 8 9 10 trace w-1 44 20 40 42 50 60 %s
                VF_INBOX_BATCH 2 17000 1 ok 2 1 2 3 4 5 6 30 500000000 7 8 9 10,20 trace w-1 44 20 40 42 50 60 %s
                """
                                .formatted(first, second, first, first, first));
        var clock = new CommitClockEvidence.Bounds(true, "test", 3, 1, 1, 1, -10L, 10L);
        var report = InboxBatchDiagnostics.report(log, 2, 1000, clock);
        assertThat(report)
                .containsEntry("tracedAttempts", 3)
                .containsEntry("attemptsWithConnectionId", 2);
        assertThat(((InboxBatchDiagnostics.Summary) report.get("all")).attempts()).isEqualTo(3);
        var slow = (List<?>) report.get("slowBatches");
        assertThat(slow).hasSize(2);
        var failure = (InboxBatchDiagnostics.SlowBatch) slow.getFirst();
        assertThat(failure.outcome()).isEqualTo("deadlock");
        assertThat(failure.connectionId()).isNull();
        assertThat(failure.stages()).doesNotContainKeys("jdbcCommit", "insert");
        var retry = (InboxBatchDiagnostics.SlowBatch) slow.getLast();
        assertThat(retry.earliestStartMs()).isEqualTo(15_990L);
        assertThat(retry.latestStartMs()).isEqualTo(16_011L);
        assertThat(retry.attempt()).isEqualTo(2);
        assertThat(retry.writer()).isEqualTo("w-3");
        assertThat(retry.connectionId()).isEqualTo(43L);
        assertThat(retry.claimIds()).containsExactly(first, second);
        assertThat(retry.queueNanos()).containsExactly(100L, 20L);
        assertThat(retry.stages())
                .containsEntry("lockSlots", new InboxBatchDiagnostics.Stage(6, 10))
                .containsEntry("occupy", new InboxBatchDiagnostics.Stage(20, 25))
                .containsEntry("insert", new InboxBatchDiagnostics.Stage(25, 31))
                .containsEntry("finish", new InboxBatchDiagnostics.Stage(50, 500_000_000))
                .containsEntry("jdbcCommit", new InboxBatchDiagnostics.Stage(60, 499_999_960));
        var invalid = new CommitClockEvidence.Bounds(false, "test", 0, 0, 0, 0, null, null);
        var unaligned = InboxBatchDiagnostics.report(log, 2, 1000, invalid);
        var batch =
                (InboxBatchDiagnostics.SlowBatch)
                        ((List<?>) unaligned.get("slowBatches")).getLast();
        assertThat(batch.earliestStartMs()).isNull();
        assertThat(batch.latestStartMs()).isNull();
        assertThat(batch.stages()).isEqualTo(retry.stages());
    }

    @Test
    void filtersCampaignAndUsesCorrectedHalfOpenWindow(@TempDir Path dir) throws IOException {
        var log =
                Files.writeString(
                        dir.resolve("hot.log"),
                        """
                VF_INBOX_BATCH 20 980 1 ok 1 1 2 3 4 5 6 7 8 1
                VF_INBOX_BATCH 2 979 1 ok 1 1 2 3 4 5 6 7 8 1
                prefix : VF_INBOX_BATCH 2 980 1 ok 2 1 2 -1 -1 -1 -1 7 4000000 1000000,2000000
                VF_INBOX_BATCH 2 10979 1 ok 1 1 2 3 4 5 600000 7 1000000 3000000
                VF_INBOX_BATCH 2 10980 1 ok 1 1 2 3 4 5 6 7 8 1
                VF_INBOX_BATCH 2 1000 1 ok 2 1 2 3 4 5 6 7 8 1
                VF_INBOX_BATCH 2 1000 1 ok 1 1 2 3 4 5 6 7 8 1 trailing
                """);
        var clock = new CommitClockEvidence.Bounds(true, "docker-redis-time", 3, 1, 1, 1, 15L, 25L);
        var report = InboxBatchDiagnostics.report(log, 2, 1000, clock);
        var all = (InboxBatchDiagnostics.Summary) report.get("all");
        assertThat(all.attempts()).isEqualTo(4);
        var opening = (InboxBatchDiagnostics.Summary) report.get("opening");
        assertThat(opening.attempts()).isEqualTo(2);
        assertThat(opening.successfulRows()).isEqualTo(3);
        assertThat(opening.queue()).isEqualTo(new InboxBatchDiagnostics.Timings(3, 2.0, 3.0, 3.0));
        assertThat(opening.stages().get("insert"))
                .isEqualTo(new InboxBatchDiagnostics.Timings(1, 0.6, 0.6, 0.6));
        assertThat(opening.stages().get("total"))
                .isEqualTo(new InboxBatchDiagnostics.Timings(2, 1.0, 4.0, 4.0));
        assertThat(opening.finishBreakdownComplete()).isFalse();
        assertThat(opening.stages().get("jdbcCommit").samples()).isZero();
    }

    @Test
    void computesRemainderPerSuccessfulBatchIncludingRetries(@TempDir Path dir) throws IOException {
        var log =
                Files.writeString(
                        dir.resolve("hot.log"),
                        """
                VF_INBOX_BATCH 2 1000 1 ok 2 1 2 3 4 5 6 11000000 20000000 8000000 1500000 1000000 1000000,2000000
                VF_INBOX_BATCH 2 1001 1 deadlock 1 1 2 3 4 5 -1 -1 -1 -1 5000000 4000000 3000000
                VF_INBOX_BATCH 2 1002 2 ok 1 1 2 3 4 5 6 8000000 11000000 0 2000000 6000000 9000000
                VF_INBOX_BATCH 2 11000 1 ok 1 1 2 3 4 5 6 7 8 1
                """);
        var clock = new CommitClockEvidence.Bounds(true, "docker-redis-time", 3, 1, 1, 1, 0L, 0L);
        var report = InboxBatchDiagnostics.report(log, 2, 1000, clock);
        var opening = (InboxBatchDiagnostics.Summary) report.get("opening");
        assertThat(opening.finishBreakdownComplete()).isTrue();
        assertThat(opening.queue()).isEqualTo(new InboxBatchDiagnostics.Timings(3, 2.0, 3.0, 3.0));
        assertThat(opening.stages())
                .containsEntry("finish", new InboxBatchDiagnostics.Timings(2, 8.0, 11.0, 11.0))
                .containsEntry("jdbcCommit", new InboxBatchDiagnostics.Timings(2, 0.0, 8.0, 8.0))
                .containsEntry(
                        "restoreAutoCommit", new InboxBatchDiagnostics.Timings(2, 1.5, 2.0, 2.0))
                .containsEntry(
                        "connectionClose", new InboxBatchDiagnostics.Timings(2, 1.0, 6.0, 6.0))
                .containsEntry("finishOther", new InboxBatchDiagnostics.Timings(2, 0.0, 0.5, 0.5));
        var all = (InboxBatchDiagnostics.Summary) report.get("all");
        assertThat(all.finishBreakdownComplete()).isFalse();
        assertThat(all.stages().get("finish").samples()).isEqualTo(3);
        assertThat(all.stages().get("finishOther").samples()).isEqualTo(2);
    }

    @Test
    void excludesMissingAndImpossibleSplitsAndRequiresSuccessfulBatches(@TempDir Path dir)
            throws IOException {
        var log =
                Files.writeString(
                        dir.resolve("hot.log"),
                        """
                VF_INBOX_BATCH 2 1000 1 error 1 1 2 3 4 5 6 7 8 1 1 1 1
                VF_INBOX_BATCH 2 11000 1 ok 1 1 2 3 4 5 6 7 8 -1 1 1 1
                VF_INBOX_BATCH 2 11001 1 ok 1 1 2 3 4 5 6 7 8 1 -1 1 1
                VF_INBOX_BATCH 2 11002 1 ok 1 1 2 3 4 5 6 7 8 1 1 -1 1
                VF_INBOX_BATCH 2 11003 1 ok 1 1 2 3 4 5 6 7 8 5 2 1 1
                VF_INBOX_BATCH 2 11004 1 ok 1 1 2 3 4 5 6 7 8 1 9223372036854775807 1 1
                VF_INBOX_BATCH 2 11005 1 ok 1 1 2 3 4 5 6 -1 8 0 0 0 1
                """);
        var clock = new CommitClockEvidence.Bounds(true, "docker-redis-time", 3, 1, 1, 1, 0L, 0L);
        var report = InboxBatchDiagnostics.report(log, 2, 1000, clock);
        var opening = (InboxBatchDiagnostics.Summary) report.get("opening");
        assertThat(opening.finishBreakdownComplete()).isFalse();
        var all = (InboxBatchDiagnostics.Summary) report.get("all");
        assertThat(all.finishBreakdownComplete()).isFalse();
        assertThat(all.successfulRows()).isEqualTo(6);
        assertThat(all.stages().get("finish").samples()).isEqualTo(5);
        for (String stage :
                List.of("jdbcCommit", "restoreAutoCommit", "connectionClose", "finishOther")) {
            assertThat(all.stages().get(stage))
                    .isEqualTo(new InboxBatchDiagnostics.Timings(0, null, null, null));
        }
    }

    @Test
    void countsRetriesWithoutDuplicatingQueueSamplesOrTimingFailures(@TempDir Path dir)
            throws IOException {
        var log =
                Files.writeString(
                        dir.resolve("hot.log"),
                        """
                VF_INBOX_BATCH 2 1000 1 duplicate 2 1 2 3 4 5 6 7 9999999 1000000,2000000
                VF_INBOX_BATCH 2 1001 2 ok 1 1 2 -1 -1 -1 -1 7 750000 7000000
                VF_INBOX_BATCH 2 1002 1 deadlock 1 1 2 3 4 -1 -1 7 9999999 3000000
                VF_INBOX_BATCH 2 1003 2 error 1 1 -1 -1 -1 -1 -1 7 9999999 9000000
                """);
        var clock =
                new CommitClockEvidence.Bounds(false, "docker-redis-time", 0, 0, 0, 0, null, null);
        var report = InboxBatchDiagnostics.report(log, 2, 1000, clock);
        assertThat(report).containsEntry("clockValid", false).doesNotContainKey("opening");
        var all = (InboxBatchDiagnostics.Summary) report.get("all");
        assertThat(all.attempts()).isEqualTo(4);
        assertThat(all.attemptedRows()).isEqualTo(5);
        assertThat(all.retries()).isEqualTo(2);
        assertThat(all.retriedRows()).isEqualTo(2);
        assertThat(all.failedRetries()).isOne();
        assertThat(all.outcomes())
                .containsEntry("ok", 1)
                .containsEntry("duplicate", 1)
                .containsEntry("deadlock", 1)
                .containsEntry("error", 1);
        assertThat(all.batchSizes()).containsEntry(2, 1).containsEntry(1, 3);
        assertThat(all.successfulBatchSizes()).hasSize(1).containsEntry(1, 1);
        assertThat(all.queue()).isEqualTo(new InboxBatchDiagnostics.Timings(3, 2.0, 3.0, 3.0));
        assertThat(all.stages().get("total").p95Ms()).isEqualTo(0.75);
        assertThat(all.stages().get("insert").p95Ms()).isNull();
    }
}
