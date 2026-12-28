package com.example.voucherflow.queue;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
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
    static final String DIRECT_PREFIX = InboxWorkerChannels.PREFIX;
    private static final int MAX_PENDING = 256;
    // 从第一条成功提交计时，后续提示不重置截止时间。
    private final int coalesceMillis;
    private final int wakeupRows;
    private final ScheduledThreadPoolExecutor sender =
            new ScheduledThreadPoolExecutor(
                    1, Thread.ofPlatform().daemon().name("claim-inbox-hints").factory());
    private final Map<Long, Pending> pending = new HashMap<>();
    private final LinkedHashSet<Long> ready = new LinkedHashSet<>();
    private final StringRedisTemplate redis;
    private final InboxWorkerChannels channels;
    private final Counter failures;
    private final Counter early;
    private final Counter received, queued, dequeued, scans, scanned, full, errors;
    private final Completions hint, scan;
    private final Counter directed, broadcast;

    private static final String METRIC = "vf.claim.inbox.worker.";

    private record Completions(Counter empty, Counter batches, Counter rows) {
        Completions(MeterRegistry registry, String origin) {
            this(
                    registry.counter(METRIC + origin + ".empty"),
                    registry.counter(METRIC + origin + ".batches"),
                    registry.counter(METRIC + origin + ".rows"));
        }

        void record(int count) {
            if (count == 0) empty.increment();
            else {
                batches.increment();
                rows.increment(count);
            }
        }
    }

    private static final class Pending {
        long rows;
        ScheduledFuture<?> timer;
        boolean expedited;
    }

    InboxWakeup(
            StringRedisTemplate redis,
            MeterRegistry metrics,
            @Value("${voucherflow.messaging.inbox-wakeup-coalesce-ms:24}") int coalesceMillis,
            @Value("${voucherflow.messaging.inbox-wakeup-rows:0}") int wakeupRows) {
        if (coalesceMillis < 0)
            throw new IllegalArgumentException("Inbox wakeup delay cannot be negative");
        if (wakeupRows < 0)
            throw new IllegalArgumentException("Inbox wakeup rows cannot be negative");
        this.coalesceMillis = coalesceMillis;
        this.wakeupRows = wakeupRows;
        this.redis = redis;
        channels = new InboxWorkerChannels(redis);
        sender.setRemoveOnCancelPolicy(true);
        metrics.gauge("vf.claim.inbox.wakeup.coalesce.ms", this, w -> w.coalesceMillis);
        metrics.gauge("vf.claim.inbox.wakeup.rows", this, w -> w.wakeupRows);
        failures = metrics.counter("vf.claim.inbox.wakeup.errors");
        early = metrics.counter("vf.claim.inbox.wakeup.early");
        received = metrics.counter(METRIC + "received");
        queued = metrics.counter(METRIC + "queued");
        dequeued = metrics.counter(METRIC + "dequeued");
        scans = metrics.counter(METRIC + "scans");
        scanned = metrics.counter(METRIC + "scanned");
        full = metrics.counter(METRIC + "full");
        errors = metrics.counter(METRIC + "errors");
        directed = metrics.counter(METRIC + "directed");
        broadcast = metrics.counter(METRIC + "broadcast");
        hint = new Completions(metrics, "hint");
        scan = new Completions(metrics, "scan");
    }

    // 仅从已成功退出受理事务的路径调用，不在写线程上等待 Redis。
    synchronized void committed(long campaignId, int inserted) {
        if (inserted <= 0 || sender.isShutdown()) return;
        if (pending.size() >= MAX_PENDING && !pending.containsKey(campaignId)) return;
        var batch = pending.computeIfAbsent(campaignId, ignored -> new Pending());
        if (batch.expedited) return;
        batch.rows += inserted;
        if (wakeupRows > 0 && batch.rows >= wakeupRows && coalesceMillis > 0) {
            if (batch.timer != null) {
                // 已到期的任务可能正排队等 Redis，保留它的位置。
                if (batch.timer.getDelay(TimeUnit.NANOSECONDS) <= 0) return;
                batch.timer.cancel(false);
            }
            batch.expedited = true;
            sender.execute(() -> send(campaignId, batch));
        } else if (batch.timer == null) {
            batch.timer =
                    sender.schedule(
                            () -> send(campaignId, batch), coalesceMillis, TimeUnit.MILLISECONDS);
        }
    }

    private void send(long campaignId, Pending batch) {
        synchronized (this) {
            // 旧定时任务即使已经开始执行，也不能移除同一活动下一批的提示。
            if (!pending.remove(campaignId, batch)) return;
        }
        if (batch.expedited) early.increment();
        try {
            String id = Long.toString(campaignId);
            if (channels.sendToOne(id)) {
                directed.increment();
            } else {
                redis.convertAndSend(CHANNEL, id);
                broadcast.increment();
            }
        } catch (RuntimeException unavailable) {
            failures.increment(); // 等下一次提示或定期扫描，不积压重试。
        }
    }

    @Override
    public void onMessage(Message message, byte[] pattern) {
        byte[] body = message.getBody();
        if (body.length == 0 || body.length > 19) return;
        if (body[0] < '1' || body[0] > '9') return;
        try {
            long campaignId = Long.parseLong(new String(body, StandardCharsets.US_ASCII));
            received.increment();
            offer(campaignId);
        } catch (NumberFormatException ignored) {
            // 跨进程提示可能损坏，定期扫描仍可取到真实待办。
        }
    }

    void offer(long campaignId) {
        synchronized (ready) {
            if (ready.size() < MAX_PENDING && ready.add(campaignId)) {
                queued.increment();
                ready.notify();
            }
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
            dequeued.increment();
            return ready.removeFirst();
        }
    }

    void recordScan(int campaigns) {
        scans.increment();
        scanned.increment(campaigns);
    }

    void recordCompletion(boolean fromScan, int count, boolean fullBatch) {
        (fromScan ? scan : hint).record(count);
        if (fullBatch) full.increment();
    }

    void recordFailure() {
        errors.increment();
    }

    @PreDestroy
    synchronized void stop() {
        sender.shutdownNow();
        pending.clear();
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(
            prefix = "voucherflow.messaging",
            name = {"integrated-claim-flow", "inbox-worker-enabled"},
            havingValue = "true")
    static class Subscription {
        @Bean
        RedisMessageListenerContainer inboxSubscription(
                RedisConnectionFactory connections, InboxWakeup wakeup, MeterRegistry metrics) {
            var subscription = new RedisMessageListenerContainer();
            subscription.setConnectionFactory(connections);
            subscription.setSubscriptionExecutor(
                    new SimpleAsyncTaskExecutor("vf-inbox-subscription-"));
            subscription.setTaskExecutor(Runnable::run);
            subscription.setRecoveryInterval(500);
            subscription.addMessageListener(
                    wakeup,
                    List.of(
                            ChannelTopic.of(CHANNEL),
                            ChannelTopic.of(DIRECT_PREFIX + UUID.randomUUID())));
            metrics.gauge(
                    "vf.claim.inbox.wakeup.subscribed",
                    subscription,
                    container -> container.isListening() ? 1 : 0);
            return subscription;
        }
    }
}
