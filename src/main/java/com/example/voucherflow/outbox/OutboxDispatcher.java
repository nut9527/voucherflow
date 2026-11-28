package com.example.voucherflow.outbox;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 根据空闲发送额度领取事件，并在线程池中执行发布和租约结算。 */
public class OutboxDispatcher {
    private static final Logger log = LoggerFactory.getLogger(OutboxDispatcher.class);
    private final OutboxLeaseService leases;
    private final RocketMqEventSender sender;
    private final ExecutorService executor;
    private final Semaphore slots;
    private final AtomicBoolean ticking = new AtomicBoolean();
    private volatile boolean stopping;

    public OutboxDispatcher(
            OutboxLeaseService leases,
            RocketMqEventSender sender,
            ExecutorService executor,
            int capacity) {
        this.leases = leases;
        this.sender = sender;
        this.executor = executor;
        this.slots = new Semaphore(capacity);
    }

    /** 按空闲发送额度领取事件，已提交到线程池的任务自行归还额度。 */
    public void tick() {
        dispatch(false);
    }

    /** 满批时随发送槽释放继续领取，领取不足一批时交回定时轮询。 */
    public void drain() {
        dispatch(true);
    }

    private void dispatch(boolean refill) {
        if (stopping || !ticking.compareAndSet(false, true)) {
            return;
        }
        try {
            int available = slots.drainPermits();
            while (available > 0) {
                boolean fullBatch = dispatchBatch(available);
                if (!refill || !fullBatch || stopping) {
                    return;
                }
                // 等一个发送任务结算后，再一起领取此刻所有空闲槽，避免轮询满载的线程池。
                slots.acquire();
                available = 1 + slots.drainPermits();
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException ex) {
            log.warn("Outbox dispatch failed: {}", ex.getClass().getSimpleName());
        } finally {
            ticking.set(false);
        }
    }

    private boolean dispatchBatch(int capacity) {
        // 调度线程只归还尚未交给发送任务的额度，任务提交成功后由发送线程归还。
        int held = capacity;
        try {
            if (stopping) {
                return false;
            }
            var events = leases.claim(capacity);
            slots.release(capacity - events.size());
            held = events.size();
            for (var event : events) {
                if (stopping) {
                    return false;
                }
                executor.execute(() -> publish(event));
                held--;
            }
            return events.size() == capacity;
        } finally {
            // 提交被拒绝或停机时仅归还本地额度，已领取的数据库租约交给过期扫描恢复。
            slots.release(held);
        }
    }

    private void publish(LeasedEvent event) {
        try {
            boolean accepted = false;
            String failure = null;
            try {
                sender.send(event);
                accepted = true;
            } catch (Exception ex) {
                failure = ex.getClass().getSimpleName();
            }
            // 发送成功与本地状态提交之间可能中断，重复发送由消费者按事件编号去重。
            boolean retained = leases.complete(event, accepted, failure);
            if (!retained) {
                log.info("Outbox lease lost eventId={}", event.eventId());
            }
        } catch (RuntimeException ex) {
            log.warn(
                    "Outbox completion failed eventId={} category={}",
                    event.eventId(),
                    ex.getClass().getSimpleName());
        } finally {
            slots.release();
        }
    }

    public void stop() {
        stopping = true;
        // 唤醒可能正在等发送槽的调度线程。dispatchBatch 会检查停机状态。
        slots.release();
    }
}
