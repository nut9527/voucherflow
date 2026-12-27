package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.example.voucherflow.inventory.StockUnitPool;
import com.example.voucherflow.queue.mapper.ClaimInboxWorkerMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.core.StringRedisTemplate;

class InboxWakeupTest {
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private InboxWakeup wakeup;

    @Test
    void reportsTheSettingsUsedByTheSender() {
        wakeup = new InboxWakeup(redis, metrics, 16, 12);
        assertThat(metrics.get("vf.claim.inbox.wakeup.coalesce.ms").gauge().value()).isEqualTo(16);
        assertThat(metrics.get("vf.claim.inbox.wakeup.rows").gauge().value()).isEqualTo(12);
    }

    @AfterEach
    void close() {
        if (wakeup != null) wakeup.stop();
    }

    @Test
    void mergesEachCampaignAndOnlyPublishesItsId() {
        wakeup = new InboxWakeup(redis, metrics, 16, 16);
        synchronized (wakeup) {
            wakeup.committed(42, 1);
            wakeup.committed(42, 1);
            wakeup.committed(43, 1);
        }
        verify(redis, timeout(3000)).convertAndSend(InboxWakeup.CHANNEL, "43");
        verify(redis).convertAndSend(InboxWakeup.CHANNEL, "42");
        assertThat(metrics.get("vf.claim.inbox.wakeup.early").counter().count()).isZero();
    }

    @Test
    void countsCommittedRowsPerCampaignAndExpeditesOnlyOnceAtCapacity() {
        wakeup = new InboxWakeup(redis, metrics, 60_000, 16);
        synchronized (wakeup) {
            for (int i = 1; i <= 256; i++) wakeup.committed(i, 5);
            wakeup.committed(257, 16);
            wakeup.committed(42, 6);
            wakeup.committed(43, 10);
            wakeup.committed(42, 5);
            wakeup.committed(42, 16);
            wakeup.committed(44, 11);
            assertThat(metrics.get("vf.claim.inbox.wakeup.early").counter().count()).isZero();
        }
        verify(redis, timeout(3000)).convertAndSend(InboxWakeup.CHANNEL, "44");
        verify(redis).convertAndSend(InboxWakeup.CHANNEL, "42");
        verifyNoMoreInteractions(redis);
        assertThat(metrics.get("vf.claim.inbox.wakeup.early").counter().count()).isEqualTo(2);
    }

    @Test
    void zeroThresholdPreservesTimerOnlyWakeup() {
        wakeup = new InboxWakeup(redis, metrics, 16, 0);
        wakeup.committed(42, 32);
        verify(redis, timeout(3000)).convertAndSend(InboxWakeup.CHANNEL, "42");
        assertThat(metrics.get("vf.claim.inbox.wakeup.early").counter().count()).isZero();
    }

    @Test
    void slowFailedPublishDoesNotBlockWritersOrLoseTheNextBatch() throws Exception {
        wakeup = new InboxWakeup(redis, metrics, 60_000, 16);
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(redis.convertAndSend(InboxWakeup.CHANNEL, "42")).thenAnswer(call -> {
            started.countDown();
            release.await(5, TimeUnit.SECONDS);
            throw new IllegalStateException("Redis unavailable");
        }).thenReturn(1L);
        wakeup.committed(42, 16);
        try {
            assertThat(started.await(3, TimeUnit.SECONDS)).isTrue();
            CompletableFuture.runAsync(() -> {
                wakeup.committed(42, 9);
                wakeup.committed(42, 7);
            }).get(2, TimeUnit.SECONDS);
            assertThat(metrics.get("vf.claim.inbox.wakeup.early").counter().count()).isEqualTo(1);
        } finally {
            release.countDown();
        }
        verify(redis, timeout(3000).times(2)).convertAndSend(InboxWakeup.CHANNEL, "42");
        assertThat(metrics.get("vf.claim.inbox.wakeup.errors").counter().count()).isEqualTo(1);
        assertThat(metrics.get("vf.claim.inbox.wakeup.early").counter().count()).isEqualTo(2);
    }

    @Test
    void deduplicatesHintsInArrivalOrderAndIgnoresMalformedPayloads() throws InterruptedException {
        wakeup = new InboxWakeup(redis, metrics, 16, 16);
        var message = mock(Message.class);
        when(message.getBody()).thenReturn("invalid".getBytes(StandardCharsets.US_ASCII));
        wakeup.onMessage(message, null);
        assertThat(wakeup.awaitCampaign(0)).isNull();
        when(message.getBody()).thenReturn("42".getBytes(StandardCharsets.US_ASCII));
        wakeup.onMessage(message, null);
        wakeup.onMessage(message, null);
        when(message.getBody()).thenReturn("43".getBytes(StandardCharsets.US_ASCII));
        wakeup.onMessage(message, null);
        assertThat(wakeup.awaitCampaign(0)).isEqualTo(42L);
        assertThat(wakeup.awaitCampaign(0)).isEqualTo(43L);
        assertThat(wakeup.awaitCampaign(0)).isNull();
    }

    @Test
    void fullCampaignYieldsToAnotherReadyCampaignBeforeContinuing() {
        wakeup = new InboxWakeup(redis, metrics, 16, 16);
        var inbox = mock(ClaimInboxWorkerMapper.class);
        var processor = mock(ClaimInboxProcessor.class);
        when(processor.processRecovering(42, 32)).thenReturn(32, 2);
        wakeup.offer(42);
        wakeup.offer(43);
        var worker = new ClaimInboxWorker(inbox, processor, Optional.of(wakeup), mock(StockUnitPool.class), 1, 32);
        try {
            worker.start();
            verify(processor, timeout(3000).times(2)).processRecovering(42, 32);
            var order = inOrder(processor);
            order.verify(processor).processRecovering(42, 32);
            order.verify(processor).processRecovering(43, 32);
            order.verify(processor).processRecovering(42, 32);
        } finally {
            worker.stop();
        }
    }

    @Test
    void lostHintStillScansAndFullBatchImmediatelyFetchesMore() {
        wakeup = new InboxWakeup(redis, metrics, 16, 16);
        var inbox = mock(ClaimInboxWorkerMapper.class);
        var processor = mock(ClaimInboxProcessor.class);
        var stock = mock(StockUnitPool.class);
        when(inbox.dueCampaigns(16)).thenReturn(List.of()).thenReturn(List.of(42L)).thenReturn(List.of());
        when(processor.processRecovering(42, 32)).thenReturn(32, 2);
        var worker = new ClaimInboxWorker(inbox, processor, Optional.of(wakeup), stock, 1, 32);
        try {
            worker.start();
            verify(stock).refillLowBuckets();
            verify(processor, timeout(3000).times(2)).processRecovering(42, 32);
        } finally {
            worker.stop();
        }
        verify(processor, times(2)).processRecovering(42, 32);
    }
}
