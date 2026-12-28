package com.example.voucherflow;

import com.example.voucherflow.InboxBatchDiagnostics.Timings;
import com.example.voucherflow.QueuedClaimLoadCheck.Sample;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

/** Group by actual client send time, including failures with no controller trace. */
final class SessionOpeningDiagnostics {
    private static final Pattern FAILURE =
            Pattern.compile(
                    "(?<!\\S)VF_SESSION_FAILURE (SESSION_BEFORE_FLUSH|SESSION_AFTER_FLUSH) "
                            + "(ACQUIRE|EXISTS|HASH_WRITE|EXPIRE|SCRIPT|UNKNOWN) "
                            + "(TIMEOUT|CONNECTION|INVALIDATED|DATA_ACCESS|OTHER) (\\d+) (\\d+) $");

    record FailureTiming(Timings operation, Timings save) {}

    record Second(
            int sent,
            int forbidden,
            int csrfInvalid,
            int other403,
            int rateLimitUnavailable,
            int rateLimited,
            Timings successfulBeforeFlush,
            Timings successfulAfterFlush,
            Map<String, Integer> failedSaves) {}

    record Report(
            Map<Long, Second> bySendSecond,
            Map<String, FailureTiming> failedSaves,
            int missingFailureDetails) {}

    private static final class Bucket {
        int sent, forbidden, csrf, other403, unavailable, limited;
        final List<Long> before = new ArrayList<>(), after = new ArrayList<>();
        final Map<String, Integer> failures = new TreeMap<>();
    }

    private static final class Durations {
        final List<Long> operation = new ArrayList<>(), save = new ArrayList<>();
    }

    private final long start;
    private final Map<Long, Bucket> opening = new TreeMap<>();
    private final Map<String, Durations> failures = new TreeMap<>();
    private int missing;

    SessionOpeningDiagnostics(long start) {
        this.start = start;
        for (long i = 0; i < 10; i++) opening.put(i, new Bucket());
    }

    private Bucket bucket(Sample sample) {
        return opening.get(Math.floorDiv(sample.startedMs() - start, 1000));
    }

    void sent(Sample sample) {
        var b = bucket(sample);
        if (b == null) return;
        b.sent++;
        if ("403_FORBIDDEN".equals(sample.code())) b.forbidden++;
        else if ("403_CSRF_INVALID".equals(sample.code())) b.csrf++;
        else if (sample.status() == 403) b.other403++;
        if ("503_RATE_LIMIT_UNAVAILABLE".equals(sample.code())) b.unavailable++;
        if ("429_RATE_LIMITED".equals(sample.code())) b.limited++;
    }

    void success(Sample sample, ReceiptDiagnostics.SessionTimes times) {
        var b = bucket(sample);
        if (b == null || times == null) return;
        if (times.before() > 0) b.before.add(times.before());
        if (times.after() > 0) b.after.add(times.after());
    }

    void failure(Sample sample, String line, int end, String firstStage) {
        // There can be one failure on each side of the first flush, including a second save in
        // finally.
        var b = bucket(sample);
        boolean foundFirst = !firstStage.startsWith("SESSION_");
        String previous = null;
        for (int i = 0; i < 2; i++) {
            var m = FAILURE.matcher(line).region(0, end);
            if (!m.find() || m.group(1).equals(previous)) break;
            previous = m.group(1);
            end = m.start();
            try {
                long operation = Long.parseLong(m.group(4)), save = Long.parseLong(m.group(5));
                boolean known = !"UNKNOWN".equals(m.group(2));
                if (operation > save || (!known && operation != 0)) continue;
                foundFirst |= firstStage.equals(previous);
                String key = previous + "/" + m.group(2) + "/" + m.group(3);
                var durations = failures.computeIfAbsent(key, ignored -> new Durations());
                if (known) durations.operation.add(operation);
                durations.save.add(save);
                if (b != null) b.failures.merge(key, 1, Integer::sum);
            } catch (NumberFormatException ignored) {
                // Ignore overflow without losing the request's original failure stage.
            }
        }
        if (!foundFirst) missing++;
    }

    Report report() {
        var seconds = new TreeMap<Long, Second>();
        opening.forEach(
                (s, b) ->
                        seconds.put(
                                s,
                                new Second(
                                        b.sent,
                                        b.forbidden,
                                        b.csrf,
                                        b.other403,
                                        b.unavailable,
                                        b.limited,
                                        Timings.of(b.before),
                                        Timings.of(b.after),
                                        b.failures)));
        var totals = new TreeMap<String, FailureTiming>();
        failures.forEach(
                (k, d) ->
                        totals.put(
                                k, new FailureTiming(Timings.of(d.operation), Timings.of(d.save))));
        return new Report(seconds, totals, missing);
    }
}
