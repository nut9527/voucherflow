package com.example.voucherflow.queue;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.protection.BoundedSingleFlight;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;

/** Lost receipts never trigger a submission. Status and detail share one recovery budget. */
@Component
@ConditionalOnProperty(name = "voucherflow.recovery.enabled", havingValue = "true")
final class ClaimRecovery {
    private record Owner(UUID id, long user) {}

    private final ClaimDecisions decisions;
    private final ClaimResultDetails details;
    private final BoundedSingleFlight<Owner, Optional<ClaimDecisions.Result>> status;
    private final BoundedSingleFlight<Owner, ClaimResultView> vouchers;
    private final Semaphore slots;
    private final Timer queue, origin;
    private final Counter overflow, timeout, unavailable;

    ClaimRecovery(
            ClaimDecisions decisions,
            ClaimResultDetails details,
            MeterRegistry metrics,
            @Value("${voucherflow.recovery.concurrency:1}") int concurrency,
            @Value("${voucherflow.recovery.queue:16}") int waiting) {
        if (concurrency < 1 || waiting < 0)
            throw new IllegalArgumentException("Invalid recovery budget");
        this.decisions = decisions;
        this.details = details;
        int total = concurrency + waiting;
        slots = new Semaphore(total);
        var permits = new Semaphore(concurrency, true);
        status =
                new BoundedSingleFlight<>(
                        total, permits, Duration.ofMillis(500), true, Duration.ofMillis(100));
        vouchers =
                new BoundedSingleFlight<>(
                        total, permits, Duration.ofMillis(500), true, Duration.ofMillis(100));
        queue = metrics.timer("vf.claim.recovery.queue");
        origin = metrics.timer("vf.claim.recovery.origin");
        overflow = metrics.counter("vf.claim.recovery.overflow");
        timeout = metrics.counter("vf.claim.recovery.timeout");
        unavailable = metrics.counter("vf.claim.recovery.unavailable");
        metrics.gauge("vf.claim.recovery.active", permits, s -> concurrency - s.availablePermits());
        metrics.gauge("vf.claim.recovery.inflight", slots, s -> total - s.availablePermits());
        metrics.gauge("vf.claim.recovery.queued", permits, Semaphore::getQueueLength);
    }

    Optional<ClaimResultView> find(UUID id, long user, boolean includeVoucher) {
        if (!slots.tryAcquire()) {
            overflow.increment();
            throw new BusinessException(ErrorCode.RESULT_UNKNOWN);
        }
        try {
            var owner = new Owner(id, user);
            var found = load(status, owner, () -> decisions.find(id, user));
            return found.map(
                    result ->
                            includeVoucher && "FULFILLED".equals(result.status())
                                    ? load(
                                            vouchers,
                                            owner,
                                            () -> details.recovered(id, user, result))
                                    : new ClaimResultView(result, null));
        } catch (BusinessException ex) {
            if (ex.code() != ErrorCode.SYSTEM_BUSY) throw ex;
            timeout.increment();
            throw new BusinessException(ErrorCode.RESULT_UNKNOWN);
        } catch (DataAccessException ex) {
            unavailable.increment();
            throw new BusinessException(ErrorCode.RESULT_UNKNOWN);
        } finally {
            slots.release();
        }
    }

    private <T> T load(BoundedSingleFlight<Owner, T> flights, Owner owner, Supplier<T> read) {
        long start = System.nanoTime();
        return flights.load(
                owner,
                () -> {
                    queue.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
                    return origin.record(read);
                });
    }
}
