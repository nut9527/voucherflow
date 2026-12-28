package com.example.voucherflow;

import static com.example.voucherflow.CommitClockEvidence.Phase.AFTER;
import static com.example.voucherflow.CommitClockEvidence.Phase.BEFORE;
import static com.example.voucherflow.CommitClockEvidence.Phase.DURING;
import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class ClockDiagnosticsTest {
    private static final String REDIS = "docker-redis-time";

    @Test
    void reportsFirstConflictInTimeOrderIncludingSkippedReadingsInIndices() {
        var d = new ClockDiagnostics();
        d.redis(DURING, 1_020_000_000L, 1_022_000_000L, 1_013_000L, false);
        d.redis(BEFORE, 990_000_000L, 1_000_000_000L, 995_000L, false);
        d.redis(DURING, 1_010_000_000L, 1_011_000_000L, null, false);
        d.redis(DURING, 1_000_000_000L, 1_002_000_000L, 1_001_000L, false);
        d.redis(DURING, 1_030_000_000L, 1_034_000_000L, 1_010_000L, false);
        d.redis(AFTER, 1_100_000_000L, 1_101_000_000L, 1_098_000L, false);

        var report = d.report(REDIS, 1_000);
        assertThat(report.readings())
                .extracting(r -> r.relativeMs())
                .containsExactly(-10L, 0L, 10L, 20L, 30L, 100L);
        assertThat(report.bounds().valid()).isFalse();
        assertThat(report.bounds().lowerClientOffsetMs()).isNull();
        assertThat(report.bounds().upperClientOffsetMs()).isNull();
        // The first incompatible intervals are [-1, 1] and [7, 9]. A later jump must not replace
        // them.
        assertThat(report.firstConflict().lowerIndex()).isEqualTo(3);
        assertThat(report.firstConflict().upperIndex()).isEqualTo(1);
        assertThat(report.firstConflict().gapMs()).isEqualTo(6);
        var during = report.phases().get(DURING);
        assertThat(during.count()).isEqualTo(3);
        assertThat(during.maxLowerMs()).isEqualTo(20);
        assertThat(during.minUpperMs()).isEqualTo(1);
    }

    @Test
    void retainsRejectedReadingsWithoutUsingThemToSupplyAMissingPhase() {
        var d = new ClockDiagnostics();
        d.redis(BEFORE, 900_000_000L, 901_000_000L, 900_000L, false);
        d.redis(DURING, 1_000_000_000L, 1_050_000_001L, 950_000L, false);
        d.redis(DURING, 1_100_000_000L, 1_101_000_000L, null, false);
        d.redis(DURING, 1_200_000_000L, 1_201_000_000L, null, true);
        d.redis(AFTER, 1_300_000_000L, 1_301_000_000L, 1_300_000L, false);

        var report = d.report(REDIS, 1_000);
        assertThat(report.readings())
                .extracting(r -> r.reason())
                .containsExactly(null, "TOO_SLOW", "NO_TIME", "ERROR", null);
        assertThat(report.readings().get(1).durationNanos()).isEqualTo(50_000_001L);
        assertThat(report.phases()).containsOnlyKeys(BEFORE, AFTER);
        assertThat(report.bounds().sampleCount()).isEqualTo(2);
        assertThat(report.bounds().valid()).isFalse();
        assertThat(report.firstConflict()).isNull();
    }

    @Test
    void acceptsExactlyFiftyMillisecondsAndKeepsFullUncertaintyWhenBoundsTouch() {
        var d = new ClockDiagnostics();
        d.redis(BEFORE, 900_000_000L, 901_000_000L, 900_000L, false);
        d.redis(DURING, 1_000_000_000L, 1_050_000_000L, 999_000L, false);
        d.redis(AFTER, 1_100_000_000L, 1_102_000_000L, 1_100_000L, false);

        var report = d.report(REDIS, 1_000);
        assertThat(report.firstConflict()).isNull();
        assertThat(report.readings().get(1).reason()).isNull();
        assertThat(report.bounds())
                .isEqualTo(new CommitClockEvidence.Bounds(true, REDIS, 3, 1, 1, 1, 0L, 51L));
    }

    @Test
    void allowsTheOriginalOneMillisecondRoundingMarginOnlyOnHostLowerBound() {
        var d = new ClockDiagnostics();
        d.host(BEFORE, 900_500_000L, 900_600_000L, 900_000L);
        d.host(DURING, 1_000_000_000L, 1_000_000_000L, 1_001_000L);
        d.host(AFTER, 1_100_000_000L, 1_100_000_000L, 1_100_000L);

        var report = d.report("client-host", 1_000);
        assertThat(report.readings().get(0).lowerOffsetMs()).isEqualTo(-1);
        assertThat(report.readings().get(0).upperOffsetMs()).isEqualTo(1);
        assertThat(report.bounds())
                .isEqualTo(
                        new CommitClockEvidence.Bounds(true, "client-host", 3, 1, 1, 1, -2L, 1L));
        assertThat(report.firstConflict()).isNull();
    }
}
