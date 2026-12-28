package com.example.voucherflow;

import static com.example.voucherflow.CommitClockEvidence.Phase.*;
import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class RedisTimeCoverageTest {
    private static final long MS = 1_000_000L;
    private final RedisTimeCoverage coverage = new RedisTimeCoverage();
    private final ClockDiagnostics readings = new ClockDiagnostics();

    private void read(CommitClockEvidence.Phase phase, long clientMs, long sourceUs) {
        long before = clientMs * MS, after = before + MS;
        readings.redis(phase, before, after, sourceUs, false);
        coverage.add(before, after, sourceUs);
    }

    private RedisTimeCoverage.Report result() {
        return coverage.report(readings.report("docker-redis-time", 100), 110 * MS, 295 * MS);
    }

    @Test
    void gradualDriftUsesWholeAdjacentIntervalsAndKeepsConflict() {
        read(BEFORE, 100, 100_000);
        read(DURING, 200, 199_000);
        read(AFTER, 300, 298_000);
        var original = readings.report("docker-redis-time", 100);
        assertThat(original.bounds().valid()).isFalse();
        assertThat(original.firstConflict().gapMs()).isEqualTo(1);
        var report = result();
        assertThat(report.model()).isEqualTo("bracket");
        assertThat(report.effective().valid()).isTrue();
        assertThat(report.effective().lowerClientOffsetMs()).isEqualTo(-99);
        assertThat(report.effective().upperClientOffsetMs()).isEqualTo(102);
        assertThat(coverage.report(original, 100 * MS, 295 * MS).effective().valid()).isFalse();
        assertThat(coverage.report(original, 110 * MS, 301 * MS).effective().valid()).isFalse();
    }

    @Test
    void fixedOffsetIsUnchanged() {
        read(BEFORE, 100, 100_000);
        read(DURING, 200, 200_000);
        read(AFTER, 300, 300_000);
        assertThat(result().effective())
                .isEqualTo(readings.report("docker-redis-time", 100).bounds());
    }

    @Test
    void missingPhaseIsNotRepaired() {
        read(BEFORE, 100, 100_000);
        read(BEFORE, 200, 199_000);
        read(AFTER, 300, 298_000);
        assertThat(result().effective().valid()).isFalse();
        assertThat(result().error()).isEqualTo("MISSING_PHASE");
    }

    @Test
    void abruptStepIsNotDrift() {
        read(BEFORE, 100, 100_000);
        read(DURING, 200, 197_000);
        read(AFTER, 300, 297_000);
        assertThat(result().error()).isEqualTo("CLOCK_STEP");
        assertThat(result().effective().valid()).isFalse();
    }

    @Test
    void gapsAndRegressionsFailClosed() {
        read(BEFORE, 100, 100_000);
        read(DURING, 200, 199_000);
        read(AFTER, 500, 498_000);
        assertThat(result().error()).isEqualTo("GAP");
        assertThat(result().effective().valid()).isFalse();
        var broken = new RedisTimeCoverage();
        broken.add(100 * MS, 101 * MS, 100_000L);
        broken.add(102 * MS, 103 * MS, 99_000L);
        assertThat(
                        broken.report(readings.report("docker-redis-time", 100), 110 * MS, 295 * MS)
                                .error())
                .isEqualTo("NON_MONOTONIC");
    }

    @Test
    void failedOrSlowProbeDoesNotFillAConflict() {
        read(BEFORE, 100, 100_000);
        read(DURING, 200, 199_000);
        coverage.add(220 * MS, 270 * MS + 1, 225_000L);
        read(AFTER, 300, 298_000);
        assertThat(result().error()).isEqualTo("INVALID_READING");
        assertThat(result().effective().valid()).isFalse();
    }
}
