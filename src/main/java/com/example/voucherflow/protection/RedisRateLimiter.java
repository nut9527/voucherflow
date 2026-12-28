package com.example.voucherflow.protection;

import com.example.voucherflow.campaign.model.ClaimMode;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.function.Supplier;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

@Component
public class RedisRateLimiter {
    private static final DefaultRedisScript<List> FIXED_WINDOW = script("redis/fixed-window.lua");
    private static final DefaultRedisScript<List> LOGIN = script("redis/login-limit.lua");
    private static final List<String> LOGIN_SCOPES = List.of("login", "login_account");
    private static final DefaultRedisScript<List> QUEUED_CLAIM =
            script("redis/queued-claim-limit.lua");
    private static final List<String> CLAIM_SCOPES = List.of("claim_user", "claim_campaign");
    private final StringRedisTemplate redis;
    private final MeterRegistry metrics;
    private final Timer queuedAdmissionTime;
    private final boolean singlePrimary;

    public RedisRateLimiter(StringRedisTemplate redis, MeterRegistry metrics) {
        this.redis = redis;
        this.metrics = metrics;
        this.queuedAdmissionTime = metrics.timer("vf.claim.queue.admission.time");
        singlePrimary =
                redis.getConnectionFactory() instanceof LettuceConnectionFactory lettuce
                        && !lettuce.isClusterAware();
    }

    private static DefaultRedisScript<List> script(String path) {
        try {
            // 规则随应用发布，初始化时固定脚本内容，避免在请求线程内检查资源时间戳。
            return new DefaultRedisScript<>(
                    new ClassPathResource(path).getContentAsString(StandardCharsets.UTF_8),
                    List.class);
        } catch (IOException ex) {
            throw new UncheckedIOException("Failed to load " + path, ex);
        }
    }

    // 两个脚本分别看到自己的键和参数。SQL 子步骤异常仍由原 observe/enforce 规则处理。
    static DefaultRedisScript<List> withSql(String sql) {
        return new DefaultRedisScript<>(
                """
                local function queued(KEYS, ARGV)
                %s
                end
                local function budget(KEYS, ARGV)
                %s
                end
                -- Defer the optional detail read until both checks have finished.
                local result = queued({KEYS[1], KEYS[2]}, {ARGV[1], ARGV[2], ARGV[3], ARGV[4]})
                if result[1] ~= 0 then return result end
                local ok, outcome = pcall(budget, {KEYS[4], KEYS[5], KEYS[6], KEYS[7]}, {ARGV[5], ARGV[6], ARGV[7], ARGV[8]})
                if not ok then outcome = 'unavailable' end
                if ARGV[9] == '1' and outcome ~= 'share' and outcome ~= 'borrow' then
                    return {0, 0, 0, outcome}
                end
                local detail = redis.pcall('GET', KEYS[3])
                return {0, 0, type(detail) == 'string' and detail or 0, outcome}
                """
                        .formatted(QUEUED_CLAIM.getScriptAsString(), sql),
                List.class);
    }

    boolean canCombine(String detailKey) {
        return detailKey != null && singlePrimary;
    }

    String acquireSql(
            long userId,
            long campaignId,
            RateLimitProperties config,
            String detailKey,
            SqlAdmissionBudget budget) {
        String prefix = "vf:limit:claim:{" + campaignId + "}:";
        return queuedAdmissionTime.record(
                () ->
                        check(
                                CLAIM_SCOPES,
                                () ->
                                        budget.withLimits(
                                                prefix + "user:" + userId,
                                                prefix + "bucket",
                                                detailKey,
                                                campaignId,
                                                config),
                                budget));
    }

    public void acquire(String key, int limit, Duration window, String scope) {
        check(
                FIXED_WINDOW,
                List.of(key),
                List.of(scope),
                Long.toString(window.toMillis()),
                Integer.toString(limit));
    }

    void acquireLogin(String address, String account, RateLimitProperties config) {
        String source = "vf:limit:login:" + address;
        // 旧来源键不变。账号键的哈希标签为完整来源键，保证 Redis Cluster 中两键同槽。
        String perAccount = "vf:limit:login:{" + source + "}:" + accountDigest(address, account);
        check(
                LOGIN,
                List.of(source, perAccount),
                LOGIN_SCOPES,
                Long.toString(config.loginWindow().toMillis()),
                Integer.toString(config.loginLimit()),
                Integer.toString(config.loginAccountLimit()));
    }

    private static String accountDigest(String address, String account) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            digest.update(address.getBytes(StandardCharsets.UTF_8));
            digest.update((byte) 0);
            return HexFormat.of()
                    .formatHex(digest.digest(account.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException(ex);
        }
    }

    public void acquireClaim(
            long userId, long campaignId, ClaimMode mode, RateLimitProperties config) {
        acquireClaim(userId, campaignId, mode, config, null);
    }

    String acquireClaim(
            long userId,
            long campaignId,
            ClaimMode mode,
            RateLimitProperties config,
            String detailKey) {
        String prefix = "vf:limit:claim:{" + campaignId + "}:";
        String userKey = prefix + "user:" + userId;
        String window = Long.toString(config.window().toMillis());
        String userLimit = Integer.toString(config.userLimit());
        if (mode == ClaimMode.QUEUED) {
            // 集群的详情键与限流键可能不在同一槽；保留原键和滚动升级中的额度。
            List<String> keys =
                    canCombine(detailKey)
                            ? List.of(userKey, prefix + "bucket", detailKey)
                            : List.of(userKey, prefix + "bucket");
            return queuedAdmissionTime.record(
                    () ->
                            check(
                                    QUEUED_CLAIM,
                                    keys,
                                    CLAIM_SCOPES,
                                    window,
                                    userLimit,
                                    Integer.toString(config.queuedRate()),
                                    Integer.toString(config.queuedBurst())));
        } else {
            return check(
                    FIXED_WINDOW,
                    List.of(userKey, prefix + "campaign"),
                    CLAIM_SCOPES,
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
        return check(scopes, () -> redis.execute(script, keys, (Object[]) arguments), null);
    }

    private String check(
            List<String> scopes, Supplier<List<?>> request, SqlAdmissionBudget budget) {
        List<?> result;
        try {
            result = request.get();
        } catch (DataAccessException ex) {
            count(scopes.getFirst(), "unavailable");
            throw AdmissionException.unavailable();
        }
        int rejected = ((Number) result.getFirst()).intValue();
        for (int i = 0; i < scopes.size(); i++) {
            if (i + 1 == rejected) {
                count(scopes.get(i), "rejected");
                throw AdmissionException.throttled(
                        ((Number) result.get(1)).longValue(), scopes.get(i));
            }
            count(scopes.get(i), "allowed");
        }
        if (budget != null) budget.decide((String) result.get(3));
        return result.size() > 2 && result.get(2) instanceof String value ? value : null;
    }

    private void count(String scope, String outcome) {
        metrics.counter("voucherflow.admission.requests", "scope", scope, "outcome", outcome)
                .increment();
    }
}
