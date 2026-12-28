package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class ClaimResultSignalsIT {
    @Container
    static final GenericContainer<?> redisContainer =
            new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);

    private static LettuceConnectionFactory connections;
    private ClaimResultWaiters remoteWaiters;
    private ClaimResultSignals publisher;
    private RedisMessageListenerContainer subscription;

    @BeforeAll
    static void connect() {
        connections =
                new LettuceConnectionFactory(
                        redisContainer.getHost(), redisContainer.getMappedPort(6379));
        connections.afterPropertiesSet();
        connections.start();
    }

    @AfterAll
    static void disconnect() {
        connections.destroy();
    }

    @BeforeEach
    void subscribe() {
        var redis = new StringRedisTemplate(connections);
        var publisherMetrics = new SimpleMeterRegistry();
        publisher =
                new ClaimResultSignals(
                        redis, new ClaimResultWaiters(3, publisherMetrics), true, publisherMetrics);
        var remoteMetrics = new SimpleMeterRegistry();
        remoteWaiters = new ClaimResultWaiters(3, remoteMetrics);
        var subscriber = new ClaimResultSignals(redis, remoteWaiters, true, remoteMetrics);
        subscription =
                new ClaimResultSignals.SubscriptionConfiguration()
                        .claimResultSubscription(connections, subscriber, remoteMetrics);
        subscription.afterPropertiesSet();
        subscription.start();
    }

    @AfterEach
    void unsubscribe() throws Exception {
        subscription.destroy();
    }

    @Test
    void batchWakesOnlyItsClaimantsAcrossInstances() throws Exception {
        UUID first = UUID.randomUUID();
        UUID second = UUID.randomUUID();
        try (var left = remoteWaiters.register(first).orElseThrow();
                var right = remoteWaiters.register(second).orElseThrow();
                var unrelated = remoteWaiters.register(UUID.randomUUID()).orElseThrow()) {
            publisher.publishCommitted(List.of(first, second));

            left.signal().get(3, TimeUnit.SECONDS);
            right.signal().get(3, TimeUnit.SECONDS);
            assertThat(unrelated.signal()).isNotCompleted();
        }
    }

    @Test
    void resubscriptionRechecksMissedResultAndAllowsLaterCommitSignal() throws Exception {
        subscription.stop();
        UUID claim = UUID.randomUUID();
        var rechecks = new AtomicInteger();
        try (var pending = remoteWaiters.register(claim, rechecks::incrementAndGet).orElseThrow()) {
            publisher.publishCommitted(claim);
            assertThat(pending.signal()).isNotCompleted();

            subscription.start();
            await().atMost(Duration.ofSeconds(3)).until(() -> rechecks.get() > 0);
            assertThat(pending.signal()).isNotCompleted();

            publisher.publishCommitted(claim);
            pending.signal().get(3, TimeUnit.SECONDS);
        }
    }
}
