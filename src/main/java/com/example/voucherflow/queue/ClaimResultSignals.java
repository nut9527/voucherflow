package com.example.voucherflow.queue;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.SubscriptionListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Component;

/**
 * Post-commit hints carry only the claim ID. The caller verifies the outcome through an owned read.
 */
@Component
final class ClaimResultSignals implements MessageListener, SubscriptionListener {
    enum Publication {
        DISABLED,
        FAILED,
        PUBLISHED
    }

    static final String CHANNEL = "vf:claim:result:v1";
    private static final DefaultRedisScript<Long> PUBLISH =
            new DefaultRedisScript<>(
                    """
                    for i = 2, #ARGV do
                        redis.call('PUBLISH', ARGV[1], ARGV[i])
                    end
                    return #ARGV - 1
                    """,
                    Long.class);

    private final StringRedisTemplate redis;
    private final ClaimResultWaiters waiters;
    private final boolean enabled;
    private final Counter publishErrors;
    private final Counter subscriptions;

    ClaimResultSignals(
            StringRedisTemplate redis,
            ClaimResultWaiters waiters,
            @Value("${voucherflow.messaging.result-wait-enabled:false}") boolean enabled,
            MeterRegistry metrics) {
        this.redis = redis;
        this.waiters = waiters;
        this.enabled = enabled;
        publishErrors = metrics.counter("vf.claim.result.signal.publish.errors");
        subscriptions = metrics.counter("vf.claim.result.signal.subscriptions");
    }

    boolean enabled() {
        return enabled;
    }

    void publishCommitted(UUID claimId) {
        if (enabled) {
            waiters.signal(claimId);
            try {
                redis.convertAndSend(CHANNEL, claimId.toString());
            } catch (RuntimeException ex) {
                publishErrors.increment();
            }
        }
    }

    Publication publishCommitted(List<UUID> claimIds) {
        if (!enabled || claimIds.isEmpty()) return Publication.DISABLED;
        var args = new String[claimIds.size() + 1];
        args[0] = CHANNEL;
        for (int i = 0; i < claimIds.size(); i++) {
            UUID id = claimIds.get(i);
            waiters.signal(id);
            args[i + 1] = id.toString();
        }
        try {
            Long published = redis.execute(PUBLISH, List.of(), (Object[]) args);
            if (published != null && published == claimIds.size()) return Publication.PUBLISHED;
        } catch (RuntimeException unavailable) {
            // 本机等待者已唤醒，跨实例发布失败仍须留给本人回源复核。
        }
        publishErrors.increment(claimIds.size());
        return Publication.FAILED;
    }

    @Override
    public void onMessage(Message message, byte[] pattern) {
        byte[] body = message.getBody();
        if (body.length == 36) {
            try {
                waiters.signal(UUID.fromString(new String(body, StandardCharsets.US_ASCII)));
            } catch (IllegalArgumentException ignored) {
                // Non-UUID messages cannot be result hints.
            }
        }
    }

    @Override
    public void onChannelSubscribed(byte[] channel, long count) {
        subscriptions.increment();
        // The subscription can reopen after missing a post-commit publication.
        waiters.recheckAfterSubscription();
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(name = "voucherflow.messaging.result-wait-enabled", havingValue = "true")
    static class SubscriptionConfiguration {
        @Bean
        @ConditionalOnProperty(
                name = "voucherflow.messaging.result-wait-subscribe-enabled",
                havingValue = "true",
                matchIfMissing = true)
        RedisMessageListenerContainer claimResultSubscription(
                RedisConnectionFactory connections,
                ClaimResultSignals signals,
                MeterRegistry metrics) {
            var subscription = new RedisMessageListenerContainer();
            subscription.setConnectionFactory(connections);
            subscription.setSubscriptionExecutor(
                    new SimpleAsyncTaskExecutor("vf-claim-result-subscription-"));
            // Only registry notifications run here. All result reads use the async request
            // executor.
            subscription.setTaskExecutor(Runnable::run);
            subscription.setRecoveryInterval(500);
            subscription.addMessageListener(signals, ChannelTopic.of(CHANNEL));
            metrics.gauge(
                    "vf.claim.result.signal.subscribed",
                    subscription,
                    container -> container.isListening() ? 1 : 0);
            return subscription;
        }
    }
}
