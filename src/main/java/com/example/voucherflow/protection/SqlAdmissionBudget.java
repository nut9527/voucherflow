package com.example.voucherflow.protection;

import com.example.voucherflow.identity.InboxSession;
import com.example.voucherflow.protection.SqlAdmissionProperties.Mode;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

/** SQL 两个入口共用一份预算。观察模式独立扣减影子额度，不影响分批切换中的执行实例。 */
@Component
public class SqlAdmissionBudget {
    public static final String PREFIX = "vf:{sql-admission}:";
    public static final String RATE = PREFIX + "rate";
    private final StringRedisTemplate redis;
    private final Mode mode;
    private final String rate, burst, global, active, campaigns;
    private final DefaultRedisScript<String> script;
    private final DefaultRedisScript<List> combined;
    private final Map<String, Counter> decisions = new HashMap<>();

    public SqlAdmissionBudget(
            StringRedisTemplate redis, SqlAdmissionProperties config, MeterRegistry metrics)
            throws IOException {
        this.redis = redis;
        mode = config.mode();
        rate = Integer.toString(config.maxRate());
        burst = Integer.toString(config.burst());
        String prefix = PREFIX + (mode == Mode.OBSERVE ? "observe:" : "enforce:");
        global = prefix + "global";
        active = prefix + "active";
        campaigns = prefix + "campaign:";
        script =
                new DefaultRedisScript<>(
                        new ClassPathResource("redis/sql-admission.lua")
                                .getContentAsString(StandardCharsets.UTF_8),
                        String.class);
        combined = RedisRateLimiter.withSql(script.getScriptAsString());
        for (var reason : List.of("share", "borrow", "global", "campaign", "unavailable")) {
            String outcome =
                    switch (reason) {
                        case "share", "borrow" -> "allowed";
                        default -> mode == Mode.ENFORCE ? "rejected" : "would_reject";
                    };
            decisions.put(
                    reason,
                    metrics.counter(
                            "vf.claim.sql.admission", "outcome", outcome, "reason", reason));
        }
    }

    boolean enabled() {
        return mode != Mode.OFF;
    }

    List<?> withLimits(
            String user,
            String campaign,
            String detail,
            long campaignId,
            RateLimitProperties limits) {
        String id = Long.toString(campaignId);
        return redis.execute(
                combined,
                List.of(user, campaign, detail, RATE, global, active, campaigns + id),
                Long.toString(limits.window().toMillis()),
                Integer.toString(limits.userLimit()),
                Integer.toString(limits.queuedRate()),
                Integer.toString(limits.queuedBurst()),
                rate,
                burst,
                id,
                Integer.toString(InboxSession.pressure()),
                mode == Mode.ENFORCE ? "1" : "0");
    }

    public void check(long campaignId) {
        if (!enabled()) return;
        String id = Long.toString(campaignId);
        String result;
        try {
            result =
                    redis.execute(
                            script,
                            List.of(RATE, global, active, campaigns + id),
                            rate,
                            burst,
                            id,
                            Integer.toString(InboxSession.pressure()));
        } catch (DataAccessException ex) {
            result = "unavailable";
        }
        decide(result);
    }

    void decide(String result) {
        decisions.get(result).increment();
        if (mode == Mode.ENFORCE && !"share".equals(result) && !"borrow".equals(result)) {
            throw AdmissionException.throttled(1000, "sql_" + result);
        }
    }
}
