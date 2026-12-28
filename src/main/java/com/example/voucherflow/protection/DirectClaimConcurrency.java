package com.example.voucherflow.protection;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.infrastructure.DirectClaimTiming;
import com.example.voucherflow.infrastructure.HttpObservation;
import com.example.voucherflow.infrastructure.RedemptionPool;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class DirectClaimConcurrency {
    private final Semaphore slots;
    private final Semaphore waiting;
    private final int burstWaitMillis;
    private final int waitMillis;
    private final Counter contended;
    private final Counter acquiredAfterWait;
    private final boolean transactionScoped;
    private final Semaphore recoveryReads = new Semaphore(2);

    public DirectClaimConcurrency(boolean enabled, int max, int waitMillis, MeterRegistry metrics) {
        this(enabled, max, waitMillis, metrics, false);
    }

    public DirectClaimConcurrency(
            boolean enabled,
            int max,
            int waitMillis,
            MeterRegistry metrics,
            boolean transactionScoped) {
        this(enabled, max, waitMillis, metrics, transactionScoped, 0);
    }

    public DirectClaimConcurrency(
            boolean enabled,
            int max,
            int waitMillis,
            MeterRegistry metrics,
            boolean transactionScoped,
            int burstWaitMillis) {
        this(enabled, max, waitMillis, metrics, transactionScoped, burstWaitMillis, null);
    }

    @Autowired
    DirectClaimConcurrency(
            @Value("${voucherflow.write-isolation.enabled:false}") boolean enabled,
            @Value("${voucherflow.write-isolation.direct-concurrency:8}") int max,
            @Value("${voucherflow.write-isolation.direct-wait-ms:0}") int waitMillis,
            MeterRegistry metrics,
            @Value("${voucherflow.messaging.integrated-claim-flow:false}")
                    boolean transactionScoped,
            @Value("${voucherflow.write-isolation.direct-burst-wait-ms:0}") int burstWaitMillis,
            ObjectProvider<RedemptionPool> pools) {
        if (max < 1)
            throw new IllegalArgumentException("Direct claim concurrency must be positive");
        if (waitMillis < 0 || waitMillis > 10)
            throw new IllegalArgumentException("Direct claim wait must be between 0 and 10 ms");
        if (burstWaitMillis < 0 || burstWaitMillis > 500)
            throw new IllegalArgumentException(
                    "Direct claim burst wait must be between 0 and 500 ms");
        this.burstWaitMillis = burstWaitMillis;
        // The initialized pool already excludes redemption connections. Leave headroom for
        // reads and fulfillment by queueing excess writers before they borrow a connection.
        var pool =
                enabled && transactionScoped && burstWaitMillis > 0 && pools != null
                        ? pools.getIfAvailable()
                        : null;
        int limit = pool == null ? max : Math.min(max, Math.max(1, pool.getMaximumPoolSize() - 1));
        slots = enabled ? new Semaphore(limit, burstWaitMillis > 0) : null;
        if (enabled) metrics.gauge("vf.claim.direct.limit", slots, ignored -> limit);
        // Preserve the short queue for the existing profiles. Budget at most two waves of
        // transactions (16 callers at 32 store writes/s) for the longer pre-transaction wait.
        int capacity = burstWaitMillis > 200 ? 2 * Math.min(max, 8) : Math.min(max, 6);
        waiting = enabled && burstWaitMillis > 0 ? new Semaphore(capacity) : null;
        if (waiting != null)
            metrics.gauge("vf.claim.direct.waiting", waiting, w -> capacity - w.availablePermits());
        this.waitMillis = waitMillis;
        this.transactionScoped = transactionScoped;
        contended = metrics.counter("vf.claim.direct.contended");
        acquiredAfterWait = metrics.counter("vf.claim.direct.wait.granted");
    }

    public boolean transactionScoped() {
        return transactionScoped;
    }

    /** Order and inventory recovery share at most two reads on the ordinary store pool. */
    public <K, V> BoundedSingleFlight<K, V> recoveryGate() {
        return new BoundedSingleFlight<>(
                16, recoveryReads, Duration.ofMillis(200), true, Duration.ofMillis(waitMillis));
    }

    // Only queue before the transaction. Recovery reads keep their independent, short deadline.
    private boolean awaitSlot() throws InterruptedException {
        if (waiting == null)
            return waitMillis > 0 && slots.tryAcquire(waitMillis, TimeUnit.MILLISECONDS);
        if (!waiting.tryAcquire()) return false;
        try {
            return slots.tryAcquire(burstWaitMillis, TimeUnit.MILLISECONDS);
        } finally {
            waiting.release();
        }
    }

    public <T> T execute(Supplier<T> claim) {
        if (slots == null) return claim.get();
        var timing = DirectClaimTiming.current();
        var trace = HttpObservation.current();
        long started = System.nanoTime();
        boolean immediate;
        try {
            // A zero-time timed acquire respects the fair semaphore's FIFO order.
            immediate =
                    waiting == null
                            ? slots.tryAcquire()
                            : slots.tryAcquire(0, TimeUnit.MILLISECONDS);
            if (!immediate) {
                contended.increment();
                if (!awaitSlot()) {
                    if (trace != null) trace.permit(System.nanoTime() - started);
                    if (timing != null) timing.waited(System.nanoTime() - started);
                    throw AdmissionException.throttled(1000, "concurrency");
                }
            }
        } catch (InterruptedException interrupted) {
            if (trace != null) trace.permit(System.nanoTime() - started);
            if (timing != null) timing.waited(System.nanoTime() - started);
            Thread.currentThread().interrupt();
            throw new BusinessException(ErrorCode.SYSTEM_BUSY);
        }
        long granted = System.nanoTime();
        try {
            if (trace != null) trace.permit(granted - started);
            if (!immediate) acquiredAfterWait.increment();
            return claim.get();
        } finally {
            slots.release();
            if (timing != null) {
                timing.waited(granted - started);
                timing.held(System.nanoTime() - granted);
            }
        }
    }
}
