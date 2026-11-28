package com.example.voucherflow.queue;

import com.example.voucherflow.protection.AdmissionException;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

@Component
public class ClaimQueueBudget {
    static final String ACCEPTED = "vf:{claim-queue}:accepted";
    private static final String SENDING = "vf:{claim-queue}:sending";
    private final StringRedisTemplate redis;
    private final ClaimQueueProperties config;
    private final MeterRegistry metrics;
    private final DefaultRedisScript<String> script = new DefaultRedisScript<>();

    public ClaimQueueBudget(
            StringRedisTemplate redis, ClaimQueueProperties config, MeterRegistry metrics) {
        this.redis = redis;
        this.config = config;
        this.metrics = metrics;
        script.setLocation(new ClassPathResource("redis/claim-queue.lua"));
        script.setResultType(String.class);
    }

    /**
     * A send token identifies this reservation until completion or expiry. Empty means confirmed.
     */
    public Optional<String> reserve(UUID id) {
        String outcome;
        try {
            outcome = execute("reserve", id, UUID.randomUUID().toString());
        } catch (DataAccessException ex) {
            throw AdmissionException.unavailable();
        }
        if ("throttled".equals(outcome)) {
            metrics.counter("vf.claim.queue.throttled").increment();
            throw AdmissionException.throttled(1000);
        }
        return "confirmed".equals(outcome) ? Optional.empty() : Optional.of(outcome);
    }

    public void confirmed(UUID id, String token) {
        execute("confirmed", id, token);
    }

    public void completed(UUID id) {
        execute("completed", id, "");
    }

    private String execute(String operation, UUID id, String token) {
        return redis.execute(
                script,
                List.of(SENDING, ACCEPTED, "vf:{claim-queue}:reservation:" + id),
                operation,
                id.toString(),
                Long.toString(
                        Math.max(1, config.serviceRate() * config.queueBudget().toMillis() / 1000)),
                Long.toString(config.queueBudget().toMillis()),
                Long.toString(config.requestTimeout().multipliedBy(3).toMillis()),
                token);
    }
}
