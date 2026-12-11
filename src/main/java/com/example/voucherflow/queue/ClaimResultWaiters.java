package com.example.voucherflow.queue;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** Groups authenticated requests for the same claim while bounding the total number of requests. */
@Component
final class ClaimResultWaiters {
    private final Map<UUID, Set<Registration>> waiting = new HashMap<>();
    private final int limit;
    private final Counter atCapacity;
    private int active;
    private int peak;

    ClaimResultWaiters(
            @Value("${voucherflow.messaging.result-wait-max-concurrent:1200}") int limit,
            MeterRegistry metrics) {
        if (limit < 1) {
            throw new IllegalArgumentException("result-wait-max-concurrent must be positive");
        }
        this.limit = limit;
        atCapacity = metrics.counter("vf.claim.result.wait.capacity.rejections");
        metrics.gauge("vf.claim.result.wait.active", this, ClaimResultWaiters::active);
        metrics.gauge("vf.claim.result.wait.peak", this, ClaimResultWaiters::peak);
    }

    Optional<Registration> register(UUID claimId) {
        return register(claimId, () -> {});
    }

    synchronized Optional<Registration> register(UUID claimId, Runnable recheckOnReconnect) {
        if (active == limit) {
            atCapacity.increment();
            return Optional.empty();
        }
        var registration = new Registration(claimId, recheckOnReconnect);
        waiting.computeIfAbsent(claimId, key -> new HashSet<>()).add(registration);
        active++;
        peak = Math.max(peak, active);
        return Optional.of(registration);
    }

    void signal(UUID claimId) {
        Set<Registration> group;
        synchronized (this) {
            group = waiting.remove(claimId);
        }
        if (group != null) {
            group.forEach(registration -> registration.signal.complete(null));
        }
    }

    void recheckAfterSubscription() {
        List<Registration> registrations;
        synchronized (this) {
            registrations = waiting.values().stream().flatMap(Set::stream).toList();
        }
        registrations.forEach(Registration::recheckIfWaiting);
    }

    private synchronized int active() {
        return active;
    }

    private synchronized int peak() {
        return peak;
    }

    final class Registration implements AutoCloseable {
        private final UUID claimId;
        private final Runnable recheckOnReconnect;
        private final CompletableFuture<Void> signal = new CompletableFuture<>();
        // Accessed only with the registry monitor.
        private boolean closed;

        private Registration(UUID claimId, Runnable recheckOnReconnect) {
            this.claimId = claimId;
            this.recheckOnReconnect = recheckOnReconnect;
        }

        CompletableFuture<Void> signal() {
            return signal;
        }

        private void recheckIfWaiting() {
            if (!signal.isDone()) {
                recheckOnReconnect.run();
            }
        }

        @Override
        public void close() {
            synchronized (ClaimResultWaiters.this) {
                if (closed) {
                    return;
                }
                closed = true;
                active--;
                var group = waiting.get(claimId);
                if (group != null && group.remove(this) && group.isEmpty()) {
                    waiting.remove(claimId);
                }
            }
            // Each request has its own future so cancellation releases only its callbacks.
            signal.cancel(false);
        }
    }
}
