package com.example.voucherflow.protection;

import java.util.concurrent.Semaphore;
import java.util.function.Supplier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class DirectClaimConcurrency {
    private final Semaphore slots;

    public DirectClaimConcurrency(
            @Value("${voucherflow.write-isolation.enabled:false}") boolean enabled,
            @Value("${voucherflow.write-isolation.direct-concurrency:8}") int max) {
        if (max < 1) throw new IllegalArgumentException("Direct claim concurrency must be positive");
        slots = enabled ? new Semaphore(max) : null;
    }

    public <T> T execute(Supplier<T> claim) {
        if (slots == null) return claim.get();
        if (!slots.tryAcquire()) throw AdmissionException.throttled(1000);
        try {
            return claim.get();
        } finally {
            slots.release();
        }
    }
}
