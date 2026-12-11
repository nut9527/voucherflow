package com.example.voucherflow.protection;

import org.springframework.stereotype.Service;

import com.example.voucherflow.campaign.model.ClaimMode;

/** 在领取业务执行前，依次检查用户在当前活动的请求额度与活动总额度。 */
@Service
public class ClaimAdmissionService {
    private final RateLimitProperties config;
    private final RedisRateLimiter limiter;

    public ClaimAdmissionService(RateLimitProperties config, RedisRateLimiter limiter) {
        this.config = config;
        this.limiter = limiter;
    }

    public void check(long userId, long campaignId, ClaimMode mode) {
        check(userId, campaignId, mode, null);
    }

    public String check(long userId, long campaignId, ClaimMode mode, String detailKey) {
        if (!config.enabled()) {
            return null;
        }
        return limiter.acquireClaim(userId, campaignId, mode, config, detailKey);
    }
}
