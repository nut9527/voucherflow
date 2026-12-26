package com.example.voucherflow.queue;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Component;

/** 消息只提供活动编号，实际可领取行和处理顺序由主库决定。 */
@Component
@ConditionalOnProperty(name = "voucherflow.messaging.integrated-claim-flow", havingValue = "true")
final class InboxWakeup implements MessageListener {
    static final String CHANNEL = "vf:claim:inbox:ready:v1";
    private static final int MAX_PENDING = 256;
    // 从第一条成功提交计时，后续提示不重置截止时间。
    private final int coalesceMillis;
    private final ScheduledExecutorService sender = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().daemon().name("claim-inbox-hints").factory());
    private final Set<Long> pending = new LinkedHashSet<>();
    private final LinkedHashSet<Long> ready = new LinkedHashSet<>();
    private final StringRedisTemplate redis;
    private final Counter failures;

    InboxWakeup(StringRedisTemplate redis, MeterRegistry metrics,
            @Value("${voucherflow.messaging.inbox-wakeup-coalesce-ms:24}") int coalesceMillis) {
        if (coalesceMillis < 0) throw new IllegalArgumentException("Inbox wakeup delay cannot be negative");
        this.coalesceMillis = coalesceMillis;
        this.redis = redis;
        metrics.gauge("vf.claim.inbox.wakeup.coalesce.ms", this, w -> w.coalesceMillis);
        failures = metrics.counter("vf.claim.inbox.wakeup.errors");
    }

    // 仅从已成功退出受理事务的路径调用，不在写线程上等待 Redis。
    synchronized void committed(long campaignId) {
        if (sender.isShutdown() || pending.size() >= MAX_PENDING || !pending.add(campaignId)) return;
        if (pending.size() == 1) sender.schedule(this::send, coalesceMillis, TimeUnit.MILLISECONDS);
    }

    private void send() {
        List<Long> ids;
        synchronized (this) {
            ids = List.copyOf(pending);
            pending.clear();
        }
        for (long id : ids) {
            try {
                redis.convertAndSend(CHANNEL, Long.toString(id));
            } catch (RuntimeException unavailable) {
                failures.increment();
                return; // 剩余活动等下一次提示或定期扫描，不积压重试。
            }
        }
    }

    @Override
    public void onMessage(Message message, byte[] pattern) {
        byte[] body = message.getBody();
        if (body.length == 0 || body.length > 19) return;
        if (body[0] < '1' || body[0] > '9') return;
        try {
            offer(Long.parseLong(new String(body, StandardCharsets.US_ASCII)));
        } catch (NumberFormatException ignored) {
            // 跨进程提示可能损坏，定期扫描仍可取到真实待办。
        }
    }

    void offer(long campaignId) {
        synchronized (ready) {
            if (ready.size() < MAX_PENDING && ready.add(campaignId)) ready.notify();
        }
    }

    Long awaitCampaign(long nanos) throws InterruptedException {
        long deadline = System.nanoTime() + nanos;
        synchronized (ready) {
            while (ready.isEmpty()) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) return null;
                TimeUnit.NANOSECONDS.timedWait(ready, remaining);
            }
            return ready.removeFirst();
        }
    }

    @PreDestroy
    synchronized void stop() {
        sender.shutdownNow();
        pending.clear();
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "voucherflow.messaging",
            name = {"integrated-claim-flow", "inbox-worker-enabled"}, havingValue = "true")
    static class Subscription {
        @Bean
        RedisMessageListenerContainer inboxSubscription(
                RedisConnectionFactory connections, InboxWakeup wakeup, MeterRegistry metrics) {
            var subscription = new RedisMessageListenerContainer();
            subscription.setConnectionFactory(connections);
            subscription.setSubscriptionExecutor(new SimpleAsyncTaskExecutor("vf-inbox-subscription-"));
            subscription.setTaskExecutor(Runnable::run);
            subscription.setRecoveryInterval(500);
            subscription.addMessageListener(wakeup, ChannelTopic.of(CHANNEL));
            metrics.gauge("vf.claim.inbox.wakeup.subscribed", subscription,
                    container -> container.isListening() ? 1 : 0);
            return subscription;
        }
    }
}
