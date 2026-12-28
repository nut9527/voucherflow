package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class InboxWriterDiagnosticsTest {
    private static final String CLAIM = "68a9cf20-56e1-3a6b-824e-d1458307ef79";
    private static final CommitClockEvidence.Bounds CLOCK =
            new CommitClockEvidence.Bounds(true, "test", 3, 1, 1, 1, 15L, 25L);
    @TempDir Path dir;

    private String row(long epoch, String writer, int attempt, String suffix) {
        return "VF_INBOX_BATCH 2 "
                + epoch
                + " "
                + attempt
                + " ok 1 1 2 3 4 5 6000000 3000000 10000000 2000000 1 2 100 trace "
                + writer
                + " 31 20 7000000 7000100 9000120 9000140 "
                + CLAIM
                + suffix
                + "\n";
    }

    @Test
    void parsesFastAttemptsAndCountsEachCollectionOnlyOncePerWriter() throws IOException {
        var path =
                Files.writeString(
                        dir.resolve("hot.log"),
                        row(1080, "w1", 1, " take 100000000 10 100000001")
                                + row(980, "w1", 1, " take 0 1 100")
                                + row(981, "w2", 1, " take 0 7 100")
                                + row(983, "w1", 2, " take -1 -1 300")
                                + row(982, "w1", 1, " take 0 1 150")
                                + row(10980, "w1", 1, " take 10000000000 55 10000000001")
                                + row(30980, "w1", 1, " take 30000000000 4 30000000001")
                                + row(40980, "w1", 1, " take 40000000000 3 40000000001"));
        var report = InboxBatchDiagnostics.report(path, 2, 1000, CLOCK);
        var writers = (InboxWriterDiagnostics.Report) report.get("writerDiagnostics");
        assertThat(writers.attempts()).hasSize(8);
        assertThat(writers.toString()).doesNotContain(CLAIM);
        var first = writers.attempts().getFirst();
        assertThat(first.insert()).isEqualTo(new InboxBatchDiagnostics.Stage(25, 6000025));
        assertThat(first.jdbcCommit()).isEqualTo(new InboxBatchDiagnostics.Stage(7000100, 9000100));
        assertThat(first.connectionId()).isEqualTo(31);
        assertThat(writers.attempts().get(3).takenNanos()).isNull();
        assertThat(writers.attempts().get(3).startNanos()).isEqualTo(300);
        var sample = writers.opening().totals();
        assertThat(sample.attempts()).isEqualTo(5);
        assertThat(sample.retries()).isOne();
        assertThat(sample.takes()).isEqualTo(3);
        assertThat(sample.depthP50()).isEqualTo(7);
        assertThat(sample.depthMax()).isEqualTo(10);
        assertThat(sample.takeInterval())
                .isEqualTo(new InboxBatchDiagnostics.Timings(1, 100.0, 100.0, 100.0));
        assertThat(sample.total()).isEqualTo(new InboxWriterDiagnostics.Duration(5, 10.0, 50.0));
        assertThat(sample.jdbcCommit().cumulativeMs()).isEqualTo(10.0);
        assertThat(sample.insert().cumulativeMs()).isEqualTo(30.0);
        assertThat(writers.opening().writers().get("w1").rows()).isEqualTo(4);
        assertThat(writers.steady().totals().rows()).isOne();
        assertThat(writers.steady().totals().takeInterval().samples()).isZero();
    }

    @Test
    void subtractsOnlyTheObservedLogCallInAnAdjacentSuccessfulWritersGap() throws IOException {
        var path =
                Files.writeString(
                        dir.resolve("gaps.log"),
                        "VF_INGRESS_LOG_BATCHED\n"
                                + row(1000, "w1", 1, " take 0 20 100")
                                + row(1001, "w2", 1, " take 0 20 100")
                                + "VF_PREV_BATCH_NS 100 11000100 19000100 "
                                + row(1020, "w1", 1, " take 20000100 18 20000200")
                                + "VF_PREV_BATCH_NS 101 11000100 19000100 "
                                + row(1021, "w2", 1, " take 20000100 18 20000200")
                                + "VF_PREV_BATCH_NS 20000200 30000300 50000300 "
                                + row(1030, "w1", 1, " take 40000100 12 40000200"));
        var report = InboxBatchDiagnostics.report(path, 2, 1000, CLOCK);
        var writers = (InboxWriterDiagnostics.Report) report.get("writerDiagnostics");
        assertThat(report.get("batchedOutput")).isEqualTo(true);
        var opening = writers.opening();
        assertThat(opening.totals().batchLog())
                .isEqualTo(new InboxWriterDiagnostics.Duration(1, 8.0, 8.0));
        assertThat(opening.totals().endToTake().p95Ms()).isEqualTo(10.0);
        assertThat(opening.writers().get("w1").endToTakeExcludingLog().p95Ms()).isEqualTo(2.0);
        assertThat(opening.writers().get("w2").batchLog().samples()).isZero();
    }

    @Test
    void retainsOldAndFailedAttemptsWithoutInventingStagesOrWindowAlignment() throws IOException {
        var path =
                Files.writeString(
                        dir.resolve("hot.log"),
                        row(1000, "w1", 1, "")
                                + "VF_INBOX_BATCH 2 1000 1 deadlock 1 1 2 3 4 5 -1 -1 500000000 -1 3 4 22 "
                                + "trace w2 -1 20 -1 -1 499999990 499999993 "
                                + CLAIM
                                + " take 3 4 5\n"
                                + "VF_INBOX_BATCH 2 1000 1 ok 1 1 2 3 4 5 6 7 8 1\n");
        var invalid = new CommitClockEvidence.Bounds(false, "test", 0, 0, 0, 0, null, null);
        var report = InboxBatchDiagnostics.report(path, 2, 1000, invalid);
        var writers = (InboxWriterDiagnostics.Report) report.get("writerDiagnostics");
        assertThat(writers.opening()).isNull();
        assertThat(writers.steady()).isNull();
        assertThat(writers.all().totals().attempts()).isEqualTo(3);
        assertThat(writers.all().totals().takes()).isOne();
        assertThat(writers.all().totals().jdbcCommit().samples()).isOne();
        assertThat(writers.attempts().getFirst().depth()).isNull();
        var failed = writers.attempts().get(1);
        assertThat(failed.relativeMs()).isNull();
        assertThat(failed.connectionId()).isNull();
        assertThat(failed.insert()).isNull();
        assertThat(failed.jdbcCommit()).isNull();
        assertThat((java.util.List<?>) report.get("slowBatches")).hasSize(1);
    }
}
