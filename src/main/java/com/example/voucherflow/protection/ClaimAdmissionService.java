package com.example.voucherflow.protection;

import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.springframework.stereotype.Service;

/** 在领取业务执行前，依次检查用户在当前活动的请求额度与活动总额度。 */
@Service
public class ClaimAdmissionService {
    private final RateLimitProperties config;
    private final RedisRateLimiter limiter;
    private final SqlAdmissionBudget sql;
    private final Map<FulfillmentMode, Map<String, Counter>> directRejections =
            new EnumMap<>(FulfillmentMode.class);

    public ClaimAdmissionService(
            RateLimitProperties config,
            RedisRateLimiter limiter,
            MeterRegistry metrics,
            SqlAdmissionBudget sql) {
        this.config = config;
        this.limiter = limiter;
        this.sql = sql;
        for (var mode : FulfillmentMode.values()) {
            String flow =
                    switch (mode) {
                        case LOCAL -> "direct";
                        case SUPPLIER -> "supplier";
                    };
            var counters = new HashMap<String, Counter>();
            for (String reason : List.of("claim_user", "claim_campaign", "concurrency")) {
                counters.put(
                        reason,
                        metrics.counter(
                                "vf.claim.direct.rejected", "flow", flow, "reason", reason));
            }
            directRejections.put(mode, counters);
        }
    }

    /** 只按预注册的来源统计直领接口实际拒绝的请求，避免在异常路径查询活动或产生动态标签。 */
    public void recordDirectRejection(FulfillmentMode mode, AdmissionException rejection) {
        if (rejection.status() != 429) return;
        var counter = directRejections.get(mode).get(rejection.scope());
        if (counter != null) counter.increment();
    }

    public void check(long userId, long campaignId, ClaimMode mode) {
        check(userId, campaignId, mode, null);
    }

    /** SQL 额度独立于原限流开关。两层检查均可能拒绝，统一由入口回查原领取号。 */
    public String checkSql(long userId, long campaignId, String detailKey) {
        if (config.enabled() && sql.enabled() && limiter.canCombine(detailKey)) {
            return limiter.acquireSql(userId, campaignId, config, detailKey, sql);
        }
        String snapshot = check(userId, campaignId, ClaimMode.QUEUED, detailKey);
        sql.check(campaignId);
        return snapshot;
    }

    public String check(long userId, long campaignId, ClaimMode mode, String detailKey) {
        if (!config.enabled()) {
            return null;
        }
        return limiter.acquireClaim(userId, campaignId, mode, config, detailKey);
    }
}
