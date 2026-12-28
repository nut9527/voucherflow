package com.example.voucherflow;

import com.example.voucherflow.CommitBoundaryDiagnostics.CommitWindow;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

/** One observation per verified voucher, on the workers' UTC clock. */
final class WorkerCommitWindow {
    private static final int SECONDS = 40;
    private static final long SECOND_US = 1_000_000L;

    private WorkerCommitWindow() {}

    record Result(
            int confirmed,
            int possible,
            int before,
            int after,
            int crossBoundary,
            List<Integer> perSecond,
            int peakPerSecond) {}

    static Result summarize(long startMs, Collection<CommitWindow> windows) {
        if (startMs <= 0 || startMs > (Long.MAX_VALUE - SECONDS * SECOND_US) / 1000)
            throw new IllegalArgumentException("Invalid observation start");
        long start = startMs * 1000;
        long end = start + SECONDS * SECOND_US;
        int[] counts = new int[SECONDS];
        int confirmed = 0, before = 0, after = 0, peak = 0;
        for (var window : windows) {
            if (window.beforeUs() <= 0
                    || window.afterUs() < window.beforeUs()
                    || window.afterUs() == Long.MAX_VALUE)
                throw new IllegalArgumentException("Invalid worker commit timestamps");
            // The probe truncates timestamps to microseconds. Round the upper bound outwards.
            long upper = window.afterUs() + 1;
            if (upper < start) {
                before++;
            } else if (window.beforeUs() >= end) {
                after++;
            } else if (window.beforeUs() >= start && upper < end) {
                confirmed++;
                int second = (int) ((window.afterUs() - start) / SECOND_US);
                peak = Math.max(peak, ++counts[second]);
            }
        }
        int possible = windows.size() - before - after;
        return new Result(
                confirmed,
                possible,
                before,
                after,
                possible - confirmed,
                Arrays.stream(counts).boxed().toList(),
                peak);
    }
}
