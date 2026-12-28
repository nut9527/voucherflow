package com.example.voucherflow.queue;

import com.example.voucherflow.inventory.StockUnitPool;
import com.example.voucherflow.queue.mapper.ClaimInboxWorkerMapper;
import jakarta.annotation.PreDestroy;
import java.util.Optional;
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
    // 新到期待办先由合并提示唤醒。兜底检查仍在原 100 ms 调度预算内，不推迟下一条提示。
    static final int SCAN_GRACE_MS = 40;
    private static final long SCAN_NANOS = TimeUnit.MILLISECONDS.toNanos(100 - SCAN_GRACE_MS);
    private final ClaimInboxWorkerMapper inbox;
    private final ClaimInboxProcessor processor;
    private final ExecutorService executor;
    private final int parallelism;
    private final int batchSize;
    private final InboxWakeup wakeup;
    private final StockUnitPool stock;

    ClaimInboxWorker(
            ClaimInboxWorkerMapper inbox,
            ClaimInboxProcessor processor,
            Optional<InboxWakeup> wakeup,
            StockUnitPool stock,
            @Value("${voucherflow.messaging.inbox-worker-parallelism:2}") int parallelism,
            @Value("${voucherflow.messaging.inbox-worker-batch-size:24}") int batchSize) {
        if (parallelism < 1 || parallelism > 32)
            throw new IllegalArgumentException("SQL inbox parallelism must be 1..32");
        if (batchSize < 1 || batchSize > ClaimDecisions.MAX_UNIT_POOL_BATCH) {
            throw new IllegalArgumentException("SQL inbox batch size must be 1..32");
        }
        this.inbox = inbox;
        this.processor = processor;
        this.wakeup = wakeup.orElse(null);
        this.stock = stock;
        this.parallelism = parallelism;
        this.batchSize = batchSize;
        this.executor =
                Executors.newFixedThreadPool(
                        parallelism,
                        Thread.ofPlatform().daemon().name("claim-inbox-worker-", 0).factory());
    }

    @EventListener(ApplicationReadyEvent.class)
    void start() {
        if (wakeup == null) {
            inbox.dueCampaigns(1);
            for (int worker = 0; worker < parallelism; worker++) executor.submit(this::consume);
        } else {
            stock.refillLowBuckets();
            inbox.dueCampaigns(CAMPAIGNS_PER_SCAN).forEach(wakeup::offer);
            for (int worker = 0; worker < parallelism; worker++) {
                boolean scanner = worker == 0;
                executor.submit(() -> consumeHints(scanner));
            }
        }
        log.info(
                "SQL claim inbox worker ready, threads={}, batchSize={}, integrated={}",
                parallelism,
                batchSize,
                wakeup != null);
    }

    // 每实例只让一个工作线程做定期兜底。持续收到提示也按时扫描，避免遗漏安静活动。
    private void consumeHints(boolean scanner) {
        long nextScan = System.nanoTime() + SCAN_NANOS;
        while (!Thread.currentThread().isInterrupted()) {
            try {
                long remaining =
                        scanner ? nextScan - System.nanoTime() : TimeUnit.SECONDS.toNanos(1);
                if (remaining <= 0) {
                    // 直接办理扫描结果，即使提示队列已满也可以恢复。
                    var due = inbox.scanCampaigns(CAMPAIGNS_PER_SCAN, SCAN_GRACE_MS);
                    wakeup.recordScan(due.size());
                    for (long id : due) {
                        if (Thread.currentThread().isInterrupted()) return;
                        processReady(id, true);
                    }
                    nextScan = System.nanoTime() + SCAN_NANOS;
                } else {
                    Long id = wakeup.awaitCampaign(remaining);
                    if (id != null) processReady(id, false);
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException failure) {
                log.warn("SQL claim inbox scan will retry", failure);
                if (!pauseAfterFailure()) return;
            }
        }
    }

    private void processReady(long campaignId, boolean fromScan) {
        try {
            // 满批活动放回队尾，可立即取下一批，不越过先到的其他活动。
            int count = processor.processRecovering(campaignId, batchSize);
            wakeup.recordCompletion(fromScan, count, count == batchSize);
            if (count == batchSize) wakeup.offer(campaignId);
        } catch (RuntimeException failure) {
            wakeup.recordFailure();
            log.warn("SQL claim inbox batch will retry, campaignId={}", campaignId, failure);
            pauseAfterFailure();
        }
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
                        completed += processor.processRecovering(campaignId, batchSize);
                    } catch (RuntimeException failure) {
                        failed = true;
                        log.warn(
                                "SQL claim inbox batch will retry, campaignId={}",
                                campaignId,
                                failure);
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
