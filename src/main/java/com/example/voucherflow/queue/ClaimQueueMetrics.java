package com.example.voucherflow.queue;

import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "voucherflow.messaging.enabled", havingValue = "true")
public class ClaimQueueMetrics {
    private static final Logger log = LoggerFactory.getLogger(ClaimQueueMetrics.class);
    private static final DefaultRedisScript<List> SAMPLE =
            new DefaultRedisScript<>(
                    """
            local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')[2]
            if not oldest then return {0, 0} end
            local t = redis.call('TIME')
            local now = t[1] * 1000 + math.floor(t[2] / 1000)
            return {redis.call('ZCARD', KEYS[1]), math.max(0, now - oldest)}
            """,
                    List.class);

    private final StringRedisTemplate redis;
    private volatile double pending = Double.NaN;
    private volatile double oldestSeconds = Double.NaN;

    public ClaimQueueMetrics(StringRedisTemplate redis, MeterRegistry metrics) {
        this.redis = redis;
        metrics.gauge("vf.claim.queue.pending", this, sampler -> sampler.pending);
        metrics.gauge(
                "vf.claim.queue.oldest.pending.seconds", this, sampler -> sampler.oldestSeconds);
    }

    @Scheduled(fixedDelayString = "${voucherflow.metrics.interval-ms:15000}")
    public void refresh() {
        try {
            List<?> sample = redis.execute(SAMPLE, List.of(ClaimQueueBudget.ACCEPTED));
            pending = ((Number) sample.get(0)).doubleValue();
            oldestSeconds = ((Number) sample.get(1)).doubleValue() / 1000;
        } catch (DataAccessException ex) {
            pending = Double.NaN;
            oldestSeconds = Double.NaN;
            log.warn("Claim queue metrics unavailable: {}", ex.getClass().getSimpleName());
        }
    }
}
