package com.example.voucherflow.queue;

import com.example.voucherflow.campaign.model.ClaimDispatch;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/** 已提交决定的缓存与唤醒均可由本人查主库恢复，派发异常不再进入发券重试路径。 */
@Component
@ConditionalOnProperty(
        prefix = "voucherflow.messaging",
        name = {"integrated-claim-flow", "inbox-worker-enabled"},
        havingValue = "true")
final class InboxResultPublisher {
    private record Batch(List<ClaimCommand> commands, long committedNanos) {}

    private static final Logger log = LoggerFactory.getLogger("vf.load.claimCommit");
    private static final int MAX_BATCHES = 64;
    private final ArrayBlockingQueue<Batch> pending = new ArrayBlockingQueue<>(MAX_BATCHES);
    private final ClaimDecisions decisions;
    private final Counter fallbacks;
    private final Counter errors;
    private final Timer elapsed;
    private final Thread worker;
    private volatile boolean closed;

    InboxResultPublisher(ClaimDecisions decisions, MeterRegistry metrics) {
        this.decisions = decisions;
        metrics.gauge("vf.claim.inbox.publish.depth", pending, ArrayBlockingQueue::size);
        fallbacks = metrics.counter("vf.claim.inbox.publish.synchronous");
        errors = metrics.counter("vf.claim.inbox.publish.errors");
        elapsed = metrics.timer("vf.claim.inbox.publish.time");
        worker = Thread.ofPlatform().daemon().name("claim-inbox-publisher").start(this::run);
    }

    void committed(List<ClaimCommand> commands) {
        long start = System.nanoTime();
        // 提交时间和 JDBC 事务窗口均取自原 Worker 线程，不能移至异步队列。
        decisions.recordCommittedBatch(ClaimDispatch.SQL_INBOX, commands);
        var batch = new Batch(List.copyOf(commands), start);
        synchronized (this) {
            if (!closed && pending.offer(batch)) return;
        }
        fallbacks.increment();
        publish(List.of(batch));
    }

    private void run() {
        try {
            while (!closed || !pending.isEmpty()) {
                var next = pending.poll(100, TimeUnit.MILLISECONDS);
                if (next == null) continue;
                var batches = new ArrayList<Batch>(4);
                batches.add(next);
                pending.drainTo(batches, 3);
                publish(batches);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void publish(List<Batch> batches) {
        var commands =
                batches.size() == 1
                        ? batches.getFirst().commands()
                        : batches.stream().flatMap(batch -> batch.commands().stream()).toList();
        try {
            var publication = decisions.publishResults(commands);
            if (publication == ClaimResultSignals.Publication.DISABLED) return;
            if (publication != ClaimResultSignals.Publication.PUBLISHED) {
                errors.increment(commands.size());
                return;
            }
        } catch (RuntimeException failure) {
            errors.increment(commands.size());
            log.warn(
                    "Committed SQL inbox notifications unavailable, recover via owned lookup",
                    failure);
            return;
        }
        long end = System.nanoTime();
        for (var batch : batches) {
            long nanos = end - batch.committedNanos();
            elapsed.record(nanos, TimeUnit.NANOSECONDS);
            if (log.isDebugEnabled()) {
                log.debug(
                        "VF_INBOX_PUBLISHED {} {} {}",
                        batch.commands().getFirst().campaignId(),
                        batch.commands().size(),
                        TimeUnit.NANOSECONDS.toMicros(nanos));
            }
        }
    }

    @PreDestroy
    void stop() {
        synchronized (this) {
            closed = true;
        }
        try {
            worker.join(2000);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } finally {
            if (worker.isAlive()) worker.interrupt();
        }
    }
}
