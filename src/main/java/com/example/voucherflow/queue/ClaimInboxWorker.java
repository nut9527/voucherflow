package com.example.voucherflow.queue;

import com.example.voucherflow.queue.mapper.ClaimInboxWorkerMapper;
import jakarta.annotation.PreDestroy;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "voucherflow.messaging.inbox-worker-enabled", havingValue = "true")
final class ClaimInboxWorker {
    private static final Logger log = LoggerFactory.getLogger(ClaimInboxWorker.class);
    private static final int CAMPAIGNS_PER_SCAN = 16;
    private final ClaimInboxWorkerMapper inbox;
    private final ClaimInboxProcessor processor;
    private final ExecutorService executor;
    private final int parallelism;
    private final int batchSize;

    ClaimInboxWorker(ClaimInboxWorkerMapper inbox, ClaimInboxProcessor processor,
            @Value("${voucherflow.messaging.inbox-worker-parallelism:2}") int parallelism,
            @Value("${voucherflow.messaging.inbox-worker-batch-size:24}") int batchSize) {
        if (parallelism < 1 || parallelism > 32) throw new IllegalArgumentException("SQL inbox parallelism must be 1..32");
        if (batchSize < 1 || batchSize > ClaimDecisions.MAX_UNIT_POOL_BATCH) {
            throw new IllegalArgumentException("SQL inbox batch size must be 1..32");
        }
        this.inbox = inbox;
        this.processor = processor;
        this.parallelism = parallelism;
        this.batchSize = batchSize;
        this.executor = Executors.newFixedThreadPool(parallelism,
                Thread.ofPlatform().daemon().name("claim-inbox-worker-", 0).factory());
    }

    @EventListener(ApplicationReadyEvent.class)
    void start() {
        inbox.dueCampaigns(1);
        for (int worker = 0; worker < parallelism; worker++) executor.submit(this::consume);
        log.info("SQL claim inbox worker ready, threads={}, batchSize={}", parallelism, batchSize);
    }

    private void consume() {
        int idleMillis = 5;
        while (!Thread.currentThread().isInterrupted()) {
            try {
                int completed = 0;
                boolean failed = false;
                for (long campaignId : inbox.dueCampaigns(CAMPAIGNS_PER_SCAN)) {
                    if (Thread.currentThread().isInterrupted()) return;
                    try {
                        completed += processor.process(campaignId, batchSize);
                    } catch (RuntimeException failure) {
                        failed = true;
                        log.warn("SQL claim inbox batch will retry, campaignId={}", campaignId, failure);
                    }
                }
                if (failed) {
                    if (!pauseAfterFailure()) return;
                } else if (completed == 0) {
                    Thread.sleep(idleMillis);
                    idleMillis = Math.min(50, idleMillis * 2);
                } else {
                    idleMillis = 5;
                }
            } catch (RuntimeException failure) {
                log.warn("SQL claim inbox scan will retry", failure);
                if (!pauseAfterFailure()) return;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private boolean pauseAfterFailure() {
        try {
            Thread.sleep(100);
            return true;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    @PreDestroy
    void stop() {
        executor.shutdownNow();
        try {
            executor.awaitTermination(3, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
