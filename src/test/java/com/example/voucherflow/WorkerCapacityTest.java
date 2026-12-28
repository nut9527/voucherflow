package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.voucherflow.WorkerCapacity.Snapshot;
import java.util.List;
import org.junit.jupiter.api.Test;

class WorkerCapacityTest {
    private static Snapshot at(long startMs, int supplied, int pending, int old) {
        return new Snapshot(
                startMs * 1_000_000,
                (startMs + 2) * 1_000_000,
                startMs,
                supplied,
                pending,
                pending,
                old,
                10);
    }

    @Test
    void subtractsPendingAndOnlyCreditsFullyEnclosedReads() {
        var s =
                WorkerCapacity.assess(
                        List.of(
                                at(-5, 100, 100, 0),
                                at(-1, 110, 90, 80),
                                at(2, 120, 80, 70),
                                at(39_997, 29_000, 160, 40),
                                at(39_999, 29_000, 140, 140),
                                at(40_002, 29_000, 120, 120)));
        assertThat(s.continuous()).isTrue();
        assertThat(s.confirmed()).isEqualTo(28_800);
        assertThat(s.possible()).isEqualTo(28_880);
        assertThat(s.minCarried()).isEqualTo(40);
    }

    @Test
    void fullNewBatchDoesNotProveUninterruptedSupply() {
        var s =
                WorkerCapacity.assess(
                        List.of(
                                at(-3, 200, 200, 0),
                                at(0, 400, 200, 0),
                                at(39_990, 450, 200, 150),
                                at(40_000, 460, 200, 190)));
        assertThat(s.continuous()).isFalse();
    }

    @Test
    void requiresBothWindowEdgesAndMonotonicCompletions() {
        assertThatThrownBy(
                        () ->
                                WorkerCapacity.assess(
                                        List.of(at(-3, 200, 200, 0), at(0, 400, 200, 100))))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(
                        () ->
                                WorkerCapacity.assess(
                                        List.of(
                                                at(-3, 200, 150, 0),
                                                at(0, 200, 200, 100),
                                                at(40_005, 300, 200, 100))))
                .isInstanceOf(IllegalStateException.class);
    }
}
