package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.example.voucherflow.inventory.StockUnitPool;
import com.example.voucherflow.queue.mapper.ClaimInboxWorkerMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.core.StringRedisTemplate;

class InboxWakeupTest {
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final InboxWakeup wakeup = new InboxWakeup(redis, metrics, 16);

    @Test
    void reportsTheDelayUsedByTheSender() {
        assertThat(metrics.get("vf.claim.inbox.wakeup.coalesce.ms").gauge().value()).isEqualTo(16);
    }

    @AfterEach
    void close() {
        wakeup.stop();
    }

    @Test
    void mergesEachCampaignAndOnlyPublishesItsId() {
        synchronized (wakeup) {
            wakeup.committed(42);
            wakeup.committed(42);
            wakeup.committed(43);
        }
        verify(redis, timeout(3000)).convertAndSend(InboxWakeup.CHANNEL, "43");
        verify(redis).convertAndSend(InboxWakeup.CHANNEL, "42");
    }

    @Test
    void deduplicatesHintsInArrivalOrderAndIgnoresMalformedPayloads() throws InterruptedException {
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
