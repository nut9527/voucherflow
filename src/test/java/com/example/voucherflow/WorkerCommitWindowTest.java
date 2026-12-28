package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import com.example.voucherflow.CommitBoundaryDiagnostics.CommitWindow;
import java.util.List;
import org.junit.jupiter.api.Test;

class WorkerCommitWindowTest {
    private static final long START_MS = 1_800_000_000_123L;
    private static final long START = START_MS * 1000;
    private static final long END = START + 40_000_000;

    @Test
    void separatesCertainCommitsFromWindowsTouchingOrStraddlingEitherBoundary() {
        var result =
                WorkerCommitWindow.summarize(
                        START_MS,
                        List.of(
                                new CommitWindow(START - 20, START - 2),
                                new CommitWindow(START - 20, START - 1),
                                new CommitWindow(START - 1, START + 5),
                                new CommitWindow(START, START),
                                new CommitWindow(END - 10, END - 2),
                                new CommitWindow(END - 10, END - 1),
                                new CommitWindow(START - 1, END + 1),
                                new CommitWindow(END, END + 1)));
        assertThat(result.before()).isOne();
        assertThat(result.after()).isOne();
        assertThat(result.confirmed()).isEqualTo(2);
        assertThat(result.possible()).isEqualTo(6);
        assertThat(result.crossBoundary()).isEqualTo(4);
        assertThat(result.perSecond()).hasSize(40);
        assertThat(result.perSecond().getFirst()).isOne();
        assertThat(result.perSecond().getLast()).isOne();
        assertThat(result.perSecond().stream().mapToInt(Integer::intValue).sum())
                .isEqualTo(result.confirmed());
    }

    @Test
    void countsEveryVoucherInABatchInTheSecondOfTheAfterCommitReading() {
        var batch = new CommitWindow(START + 900_000, START + 1_000_000);
        var result =
                WorkerCommitWindow.summarize(
                        START_MS, List.of(batch, batch, new CommitWindow(START, START + 999_999)));
        assertThat(result.perSecond()).startsWith(1, 2, 0);
        assertThat(result.peakPerSecond()).isEqualTo(2);
        assertThat(result.confirmed()).isEqualTo(3);
        assertThat(result.crossBoundary()).isZero();
    }

    @Test
    void keepsAllFortySecondsWhenNothingCommits() {
        var result = WorkerCommitWindow.summarize(START_MS, List.of());
        assertThat(result.perSecond()).hasSize(40).containsOnly(0);
        assertThat(result.peakPerSecond()).isZero();
        assertThat(result.possible()).isZero();
    }

    @Test
    void rejectsMissingReversedAndOverflowingTimestamps() {
        for (var window :
                List.of(
                        new CommitWindow(0, START),
                        new CommitWindow(-1, START),
                        new CommitWindow(START, START - 1),
                        new CommitWindow(END, Long.MAX_VALUE))) {
            assertThatIllegalArgumentException()
                    .isThrownBy(() -> WorkerCommitWindow.summarize(START_MS, List.of(window)));
        }
        for (long start : new long[] {0, -1, Long.MAX_VALUE / 1000, Long.MAX_VALUE}) {
            assertThatIllegalArgumentException()
                    .isThrownBy(() -> WorkerCommitWindow.summarize(start, List.of()));
        }
    }
}
