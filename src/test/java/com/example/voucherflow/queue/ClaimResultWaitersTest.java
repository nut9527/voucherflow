package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.connection.DefaultMessage;
import org.springframework.data.redis.core.StringRedisTemplate;

class ClaimResultWaitersTest {
    @Test
    void duplicateWaitsShareSignalButUseCapacityPerRequest() {
        var metrics = new SimpleMeterRegistry();
        var waiters = new ClaimResultWaiters(2, metrics);
        UUID claim = UUID.randomUUID();
        var first = waiters.register(claim).orElseThrow();
        var second = waiters.register(claim).orElseThrow();
        assertThat(waiters.register(UUID.randomUUID())).isEmpty();

        waiters.signal(claim);

        assertThat(first.signal()).isCompleted();
        assertThat(second.signal()).isCompleted();
        assertThat(waiters.register(UUID.randomUUID())).isEmpty();
        first.close();
        second.close();
        assertThat(metrics.get("vf.claim.result.wait.active").gauge().value()).isZero();
        assertThat(metrics.get("vf.claim.result.wait.peak").gauge().value()).isEqualTo(2);
    }

    @Test
    void closedRegistrationCancelsOnlyItsOwnContinuationAndCanBeReplaced() {
        var waiters = new ClaimResultWaiters(2, new SimpleMeterRegistry());
        UUID claim = UUID.randomUUID();
        var cancelled = waiters.register(claim).orElseThrow();
        var waiting = waiters.register(claim).orElseThrow();

        cancelled.close();
        var replacement = waiters.register(claim).orElseThrow();
        cancelled.close();
        assertThat(waiters.register(claim)).isEmpty();
        waiters.signal(claim);
        waiters.signal(claim);

        assertThat(cancelled.signal()).isCancelled();
        assertThat(waiting.signal()).isCompleted();
        assertThat(replacement.signal()).isCompleted();
    }

    @Test
    void localSignalSurvivesBadPublishAndReconnectKeepsFutureSignalsArmed() {
        var metrics = new SimpleMeterRegistry();
        var waiters = new ClaimResultWaiters(2, metrics);
        var redis = mock(StringRedisTemplate.class);
        when(redis.convertAndSend(anyString(), anyString()))
                .thenThrow(new DataAccessResourceFailureException("offline"));
        var signals = new ClaimResultSignals(redis, waiters, true, metrics);
        UUID local = UUID.randomUUID();
        UUID pending = UUID.randomUUID();
        var rechecks = new AtomicInteger();
        try (var published = waiters.register(local).orElseThrow();
                var missed = waiters.register(pending, rechecks::incrementAndGet).orElseThrow()) {
            signals.publishCommitted(local);
            assertThat(published.signal()).isCompleted();
            assertThat(missed.signal()).isNotCompleted();
            assertThat(metrics.get("vf.claim.result.signal.publish.errors").counter().count())
                    .isEqualTo(1);

            signals.onChannelSubscribed(channel(), 1);
            assertThat(rechecks.get()).isEqualTo(1);
            assertThat(missed.signal()).isNotCompleted();
            signals.onMessage(new DefaultMessage(channel(), bytes(pending.toString())), null);
            assertThat(missed.signal()).isCompleted();
        }
    }

    @Test
    void aRemoteNotificationWakesOnlyTheClaimItNames() {
        var metrics = new SimpleMeterRegistry();
        var waiters = new ClaimResultWaiters(2, metrics);
        var signals =
                new ClaimResultSignals(mock(StringRedisTemplate.class), waiters, true, metrics);
        UUID claim = UUID.randomUUID();
        try (var intended = waiters.register(claim).orElseThrow();
                var unrelated = waiters.register(UUID.randomUUID()).orElseThrow()) {
            signals.onMessage(new DefaultMessage(channel(), bytes("x".repeat(36))), null);
            assertThat(intended.signal()).isNotCompleted();
            signals.onMessage(new DefaultMessage(channel(), bytes(claim.toString())), null);
            assertThat(intended.signal()).isCompleted();
            assertThat(unrelated.signal()).isNotCompleted();
        }
    }

    private static byte[] channel() {
        return bytes(ClaimResultSignals.CHANNEL);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.US_ASCII);
    }
}
