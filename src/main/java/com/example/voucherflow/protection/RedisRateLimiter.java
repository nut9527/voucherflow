package com.example.voucherflow.protection;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;

import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import com.example.voucherflow.campaign.model.ClaimMode;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

@Component
public class RedisRateLimiter {
    private static final DefaultRedisScript<List> FIXED_WINDOW = script("redis/fixed-window.lua");
    private static final DefaultRedisScript<List> QUEUED_CLAIM = script("redis/queued-claim-limit.lua");
    private final StringRedisTemplate redis;
    private final MeterRegistry metrics;
    private final Timer queuedAdmissionTime;
    private final boolean singlePrimary;

    public RedisRateLimiter(StringRedisTemplate redis, MeterRegistry metrics) {
        this.redis = redis;
        this.metrics = metrics;
        this.queuedAdmissionTime = metrics.timer("vf.claim.queue.admission.time");
        singlePrimary = redis.getConnectionFactory() instanceof LettuceConnectionFactory lettuce && !lettuce.isClusterAware();
    }

    private static DefaultRedisScript<List> script(String path) {
        try {
            // 规则随应用发布，初始化时固定脚本内容，避免在请求线程内检查资源时间戳。
            return new DefaultRedisScript<>(new ClassPathResource(path).getContentAsString(StandardCharsets.UTF_8),
                    List.class);
        } catch (IOException ex) {
            throw new UncheckedIOException("Failed to load " + path, ex);
        }
    }

    public void acquire(String key, int limit, Duration window, String scope) {
        check(
                FIXED_WINDOW,
                List.of(key),
                List.of(scope),
                Long.toString(window.toMillis()),
                Integer.toString(limit));
    }

    public void acquireClaim(
            long userId, long campaignId, ClaimMode mode, RateLimitProperties config) {
        acquireClaim(userId, campaignId, mode, config, null);
    }

    String acquireClaim(long userId, long campaignId, ClaimMode mode, RateLimitProperties config, String detailKey) {
        String prefix = "vf:limit:claim:{" + campaignId + "}:";
        String userKey = prefix + "user:" + userId;
        var scopes = List.of("claim_user", "claim_campaign");
        String window = Long.toString(config.window().toMillis());
        String userLimit = Integer.toString(config.userLimit());
        if (mode == ClaimMode.QUEUED) {
            // 集群的详情键与限流键可能不在同一槽；保留原键和滚动升级中的额度。
            List<String> keys = detailKey != null && singlePrimary
                    ? List.of(userKey, prefix + "bucket", detailKey) : List.of(userKey, prefix + "bucket");
            return queuedAdmissionTime.record(() -> check(
                    QUEUED_CLAIM,
                    keys,
                    scopes,
                    window,
                    userLimit,
                    Integer.toString(config.queuedRate()),
                    Integer.toString(config.queuedBurst())));
        } else {
            return check(
                    FIXED_WINDOW,
                    List.of(userKey, prefix + "campaign"),
                    scopes,
                    window,
                    userLimit,
                    Integer.toString(config.campaignLimit()));
        }
    }

    private String check(
            DefaultRedisScript<List> script,
            List<String> keys,
            List<String> scopes,
            String... arguments) {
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
        return result.size() > 2 && result.get(2) instanceof String value ? value : null;
    }

    private void count(String scope, String outcome) {
        metrics.counter("voucherflow.admission.requests", "scope", scope, "outcome", outcome)
                .increment();
    }
}
