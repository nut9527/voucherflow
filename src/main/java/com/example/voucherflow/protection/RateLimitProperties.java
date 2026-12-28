package com.example.voucherflow.protection;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** 配置登录、用户与直领活动的固定窗口，以及排队活动令牌桶的补充速率和容量。 */
@ConfigurationProperties("voucherflow.rate-limit")
public record RateLimitProperties(
        @DefaultValue("false") boolean enabled,
        @DefaultValue("2") int userLimit,
        @DefaultValue("100") int campaignLimit,
        @DefaultValue("30") int loginLimit,
        @DefaultValue("1s") Duration window,
        @DefaultValue("1m") Duration loginWindow,
        @DefaultValue("100") int queuedRate,
        @DefaultValue("100") int queuedBurst,
        @DefaultValue("10") int loginAccountLimit) {
    @ConstructorBinding
    public RateLimitProperties {
        if (userLimit < 1
                || campaignLimit < 1
                || loginLimit < 1
                || loginAccountLimit < 1
                || queuedRate < 1
                || queuedBurst < 1
                || window.toMillis() < 1
                || window.compareTo(Duration.ofHours(1)) > 0
                || loginWindow.toMillis() < 1
                || loginWindow.compareTo(Duration.ofHours(1)) > 0) {
            throw new IllegalArgumentException("Invalid rate limit configuration");
        }
    }

    public RateLimitProperties(
            boolean enabled,
            int userLimit,
            int campaignLimit,
            int loginLimit,
            Duration window,
            Duration loginWindow,
            int queuedRate,
            int queuedBurst) {
        this(
                enabled,
                userLimit,
                campaignLimit,
                loginLimit,
                window,
                loginWindow,
                queuedRate,
                queuedBurst,
                10);
    }
}
