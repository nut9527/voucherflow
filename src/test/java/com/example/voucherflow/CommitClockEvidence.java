package com.example.voucherflow;

import java.util.EnumMap;
import java.util.List;

/**
 * Bounds for mapping a wall timestamp from the commit clock onto the load client's monotonic
 * timeline.
 */
final class CommitClockEvidence {
    private static final long NANOS_PER_MS = 1_000_000;

    private CommitClockEvidence() {}

    enum Phase {
        BEFORE,
        DURING,
        AFTER
    }

    record Sample(Phase phase, long lowerOffsetMs, long upperOffsetMs) {
        static Sample of(
                Phase phase,
                long clientBeforeEpochNanos,
                long clientAfterEpochNanos,
                long sourceEpochMicros) {
            long lower =
                    Math.floorDiv(clientBeforeEpochNanos, NANOS_PER_MS)
                            - ceilDiv(sourceEpochMicros, 1_000);
            long upper =
                    ceilDiv(clientAfterEpochNanos, NANOS_PER_MS)
                            - Math.floorDiv(sourceEpochMicros, 1_000);
            return new Sample(phase, lower, upper);
        }
    }

    record Bounds(
            boolean valid,
            String source,
            int sampleCount,
            int beforeSamples,
            int duringSamples,
            int afterSamples,
            Long lowerClientOffsetMs,
            Long upperClientOffsetMs) {
        long earliest(long sourceMs) {
            return sourceMs + lowerClientOffsetMs;
        }

        long latest(long sourceMs) {
            // The source log only includes whole milliseconds.
            return sourceMs + upperClientOffsetMs + 1;
        }

        boolean entirelyWithin(long sourceMs, long start, long end) {
            return valid && earliest(sourceMs) >= start && latest(sourceMs) < end;
        }
    }

    static Bounds summarize(String source, List<Sample> samples) {
        var numberByPhase = new EnumMap<Phase, Integer>(Phase.class);
        long lowest = Long.MAX_VALUE, highest = Long.MIN_VALUE;
        long intersectionLower = Long.MIN_VALUE, intersectionUpper = Long.MAX_VALUE;
        for (var sample : samples) {
            numberByPhase.merge(sample.phase, 1, Integer::sum);
            lowest = Math.min(lowest, sample.lowerOffsetMs);
            highest = Math.max(highest, sample.upperOffsetMs);
            intersectionLower = Math.max(intersectionLower, sample.lowerOffsetMs);
            intersectionUpper = Math.min(intersectionUpper, sample.upperOffsetMs);
        }
        // Overlapping readings support a common clock offset. Retain the full observed uncertainty.
        boolean valid =
                numberByPhase.size() == Phase.values().length
                        && intersectionLower <= intersectionUpper;
        return new Bounds(
                valid,
                source,
                samples.size(),
                numberByPhase.getOrDefault(Phase.BEFORE, 0),
                numberByPhase.getOrDefault(Phase.DURING, 0),
                numberByPhase.getOrDefault(Phase.AFTER, 0),
                valid ? lowest : null,
                valid ? highest : null);
    }

    static long ceilDiv(long value, long divisor) {
        return Math.ceilDiv(value, divisor);
    }
}
