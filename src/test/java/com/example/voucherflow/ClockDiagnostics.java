package com.example.voucherflow;

import com.example.voucherflow.CommitClockEvidence.Phase;
import com.example.voucherflow.CommitClockEvidence.Sample;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;

/**
 * Per-round observations. Only the original CommitClockEvidence rules determine validity and usable
 * bounds.
 */
final class ClockDiagnostics {
    private record Observation(
            Phase phase, long before, long elapsed, Sample sample, String reason) {}

    private final ConcurrentLinkedQueue<Observation> observations = new ConcurrentLinkedQueue<>();

    void host(Phase phase, long before, long after, long sourceMicros) {
        var sample = Sample.of(phase, before, after, sourceMicros);
        // System.currentTimeMillis() may round the source time down by one millisecond.
        var adjusted = new Sample(phase, sample.lowerOffsetMs() - 1, sample.upperOffsetMs());
        observations.add(new Observation(phase, before, after - before, adjusted, null));
    }

    void redis(Phase phase, long before, long after, Long sourceMicros, boolean failed) {
        String reason =
                failed
                        ? "ERROR"
                        : sourceMicros == null
                                ? "NO_TIME"
                                : after - before > TimeUnit.MILLISECONDS.toNanos(50)
                                        ? "TOO_SLOW"
                                        : null;
        Sample sample = reason == null ? Sample.of(phase, before, after, sourceMicros) : null;
        observations.add(new Observation(phase, before, after - before, sample, reason));
    }

    record Reading(
            Phase phase,
            long relativeMs,
            long durationNanos,
            Long lowerOffsetMs,
            Long upperOffsetMs,
            String reason) {}

    record Range(int count, long maxLowerMs, long minUpperMs) {
        Range merge(Range other) {
            return new Range(
                    count + other.count,
                    Math.max(maxLowerMs, other.maxLowerMs),
                    Math.min(minUpperMs, other.minUpperMs));
        }
    }

    record Conflict(int lowerIndex, int upperIndex, long gapMs) {}

    record Report(
            CommitClockEvidence.Bounds bounds,
            Map<Phase, Range> phases,
            Conflict firstConflict,
            List<Reading> readings) {}

    Report report(String source, long hotStartEpochMs) {
        var phases = new EnumMap<Phase, Range>(Phase.class);
        var accepted = new ArrayList<Sample>();
        var readings = new ArrayList<Reading>();
        Conflict conflict = null;
        int lower = -1, upper = -1;
        // Concurrent samples may finish out of order. Index the same snapshot used by the gate.
        for (var o :
                observations.stream()
                        .sorted(Comparator.comparingLong(Observation::before))
                        .toList()) {
            var sample = o.sample;
            int index = readings.size();
            readings.add(
                    new Reading(
                            o.phase,
                            Math.floorDiv(o.before, 1_000_000L) - hotStartEpochMs,
                            o.elapsed,
                            sample == null ? null : sample.lowerOffsetMs(),
                            sample == null ? null : sample.upperOffsetMs(),
                            o.reason));
            if (sample == null) continue;
            accepted.add(sample);
            phases.merge(
                    o.phase,
                    new Range(1, sample.lowerOffsetMs(), sample.upperOffsetMs()),
                    Range::merge);
            if (conflict != null) continue;
            if (lower < 0 || sample.lowerOffsetMs() > readings.get(lower).lowerOffsetMs)
                lower = index;
            if (upper < 0 || sample.upperOffsetMs() < readings.get(upper).upperOffsetMs)
                upper = index;
            long gap = readings.get(lower).lowerOffsetMs - readings.get(upper).upperOffsetMs;
            if (gap > 0) conflict = new Conflict(lower, upper, gap);
        }
        return new Report(
                CommitClockEvidence.summarize(source, accepted), phases, conflict, readings);
    }
}
