package com.example.voucherflow.protection;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.List;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

@Component
public class RedisRateLimiter {
    private final StringRedisTemplate redis;
    private final MeterRegistry metrics;
    private final DefaultRedisScript<List> script = new DefaultRedisScript<>();

    public RedisRateLimiter(StringRedisTemplate redis, MeterRegistry metrics) {
        this.redis = redis;
        this.metrics = metrics;
        script.setLocation(new ClassPathResource("redis/fixed-window.lua"));
        script.setResultType(List.class);
    }

    public void acquire(String key, int limit, Duration window, String scope) {
        check(
                List.of(key),
                List.of(scope),
                Long.toString(window.toMillis()),
                Integer.toString(limit));
    }

    public void acquireClaim(long userId, long campaignId, RateLimitProperties config) {
        String prefix = "vf:limit:claim:{" + campaignId + "}:";
        check(
                List.of(prefix + "user:" + userId, prefix + "campaign"),
                List.of("claim_user", "claim_campaign"),
                Long.toString(config.window().toMillis()),
                Integer.toString(config.userLimit()),
                Integer.toString(config.campaignLimit()));
    }

    private void check(List<String> keys, List<String> scopes, String... arguments) {
        List<?> result;
        try {
            result = redis.execute(script, keys, (Object[]) arguments);
        } catch (DataAccessException ex) {
            count(scopes.getFirst(), "unavailable");
            throw AdmissionException.unavailable();
        }
        int rejected = ((Number) result.getFirst()).intValue();
        for (int i = 0; i < scopes.size(); i++) {
            if (i + 1 == rejected) {
                count(scopes.get(i), "rejected");
                throw AdmissionException.throttled(((Number) result.get(1)).longValue());
            }
            count(scopes.get(i), "allowed");
        }
    }

    private void count(String scope, String outcome) {
        metrics.counter("voucherflow.admission.requests", "scope", scope, "outcome", outcome)
                .increment();
    }
}
