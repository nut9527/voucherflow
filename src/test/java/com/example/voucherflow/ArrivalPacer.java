package com.example.voucherflow;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/** Shared open-loop clock for business loads and fixed-response calibration. */
final class ArrivalPacer {
    private ArrivalPacer() {}

    static void awaitArrival(long due) throws InterruptedException {
        // Windows can round a sub-millisecond park to a 15 ms tick, bunching requests.
        long spinNanos = TimeUnit.MILLISECONDS.toNanos(2);
        long remaining;
        while ((remaining = due - System.nanoTime()) > 0) {
            if (remaining > spinNanos)
                Thread.sleep(Duration.ofNanos(remaining - spinNanos));
            else
                Thread.onSpinWait();
        }
    }
}
