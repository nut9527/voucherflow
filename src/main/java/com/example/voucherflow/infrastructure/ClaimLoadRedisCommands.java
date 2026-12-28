package com.example.voucherflow.infrastructure;

import io.lettuce.core.RedisFuture;
import io.lettuce.core.event.command.CommandListener;
import io.lettuce.core.event.command.CommandStartedEvent;
import io.lettuce.core.protocol.CommandType;
import io.lettuce.core.protocol.CommandWrapper;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.stereotype.Component;

/** 各压测进程的 Lettuce 客户端观测。只保留命令类型和统计量，不读取键、参数、结果或错误文本。 */
@Component
@ConditionalOnProperty(name = "voucherflow.load.resource-sampling", havingValue = "true")
final class ClaimLoadRedisCommands implements BeanPostProcessor, CommandListener {
    private final LongSupplier nanos;
    private final AtomicInteger inFlight = new AtomicInteger();
    private final AtomicInteger peak = new AtomicInteger();
    private final LongAdder untracked = new LongAdder();
    private final Map<String, Counts> byType = new ConcurrentHashMap<>();

    ClaimLoadRedisCommands() {
        this(System::nanoTime);
    }

    ClaimLoadRedisCommands(LongSupplier nanos) {
        this.nanos = nanos;
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String name) {
        // Lettuce 在建连时复制监听器列表，不能等 ApplicationReadyEvent 再登记。
        if (bean instanceof LettuceConnectionFactory factory && factory.isRunning()) {
            factory.getRequiredNativeClient().addListener(this);
        }
        return bean;
    }

    @Override
    public void commandStarted(CommandStartedEvent event) {
        var command = event.getCommand();
        RedisFuture<?> future = CommandWrapper.unwrap(command, RedisFuture.class);
        if (future == null) {
            untracked.increment();
            return;
        }
        String name = command.getType() instanceof CommandType type ? type.name() : "OTHER";
        var counts = byType.computeIfAbsent(name, ignored -> new Counts());
        counts.started.increment();
        peak.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
        long start = nanos.getAsLong();
        // 从命令写入到客户端 Future 完成，含客户端排队及网络时间。取消也必须归还在途计数。
        future.whenComplete(
                (ignored, error) -> {
                    long elapsed = nanos.getAsLong() - start;
                    inFlight.decrementAndGet();
                    counts.elapsed.add(elapsed);
                    if (elapsed > 100_000_000L) counts.slow.increment();
                    if (error != null) counts.failed.increment();
                    if (error instanceof CancellationException) counts.cancelled.increment();
                    counts.completed.increment();
                });
    }

    record Totals(
            long started,
            long completed,
            long failed,
            long cancelled,
            long over100Ms,
            double totalMs) {}

    record Snapshot(
            long started,
            long completed,
            long failed,
            long cancelled,
            long over100Ms,
            double totalMs,
            int inFlight,
            int peakInFlight,
            long untracked,
            Map<String, Totals> byType) {}

    private static final class Counts {
        final LongAdder started = new LongAdder();
        final LongAdder completed = new LongAdder();
        final LongAdder failed = new LongAdder();
        final LongAdder cancelled = new LongAdder();
        final LongAdder slow = new LongAdder();
        final LongAdder elapsed = new LongAdder();

        Totals totals() {
            return new Totals(
                    started.sum(),
                    completed.sum(),
                    failed.sum(),
                    cancelled.sum(),
                    slow.sum(),
                    elapsed.sum() / 1_000_000.0);
        }
    }

    Snapshot snapshot() {
        // 单采样线程。跨采样边界的在途命令计入新区间峰值，其他计数器保持累计。
        int current = inFlight.get();
        int high = Math.max(current, peak.getAndSet(current));
        var totals = new TreeMap<String, Totals>();
        byType.forEach((type, counts) -> totals.put(type, counts.totals()));
        long started = 0, completed = 0, failed = 0, cancelled = 0, slow = 0;
        double totalMs = 0;
        for (var t : totals.values()) {
            started += t.started;
            completed += t.completed;
            failed += t.failed;
            cancelled += t.cancelled;
            slow += t.over100Ms;
            totalMs += t.totalMs;
        }
        return new Snapshot(
                started,
                completed,
                failed,
                cancelled,
                slow,
                totalMs,
                current,
                high,
                untracked.sum(),
                totals);
    }
}
