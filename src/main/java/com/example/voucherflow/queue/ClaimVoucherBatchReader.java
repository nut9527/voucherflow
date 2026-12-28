package com.example.voucherflow.queue;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.redemption.VoucherDtos;
import com.example.voucherflow.redemption.VoucherOwnerKey;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.stream.IntStream;

/** 将等候中的本人券查询合成短批。收集期间不借用数据库连接或查询额度。 */
final class ClaimVoucherBatchReader implements AutoCloseable {
    private static final long READ_TIMEOUT_MILLIS = 500;

    private record Pending(
            VoucherOwnerKey owner, long queuedAt, CompletableFuture<VoucherDtos.Detail> result) {
        Pending(VoucherOwnerKey owner) {
            this(owner, System.nanoTime(), new CompletableFuture<>());
        }
    }

    private final int batchSize;
    private final long batchWaitNanos;
    private final Function<List<VoucherOwnerKey>, Map<VoucherOwnerKey, VoucherDtos.Detail>> query;
    private final ArrayBlockingQueue<Pending> queue = new ArrayBlockingQueue<>(256);
    private final List<Thread> loaders;
    private volatile boolean closed;

    ClaimVoucherBatchReader(
            int batchSize,
            Duration batchWait,
            int loaderCount,
            Function<List<VoucherOwnerKey>, Map<VoucherOwnerKey, VoucherDtos.Detail>> query) {
        this.batchSize = batchSize;
        this.batchWaitNanos = batchWait.toNanos();
        this.query = query;
        loaders =
                IntStream.range(0, loaderCount)
                        .mapToObj(
                                index ->
                                        Thread.ofPlatform()
                                                .daemon()
                                                .name("claim-voucher-batch-" + index)
                                                .unstarted(this::run))
                        .toList();
        loaders.forEach(Thread::start);
    }

    private Pending submit(VoucherOwnerKey owner) {
        var pending = new Pending(owner);
        synchronized (this) {
            if (closed || !queue.offer(pending)) throw busy();
        }
        return pending;
    }

    CompletableFuture<VoucherDtos.Detail> readAsync(VoucherOwnerKey owner) {
        var pending = submit(owner);
        var result = pending.result().orTimeout(READ_TIMEOUT_MILLIS, MILLISECONDS);
        // 超时或断连只撤销这一位持券人的请求。已经取走的批次仍由读取线程完成。
        result.whenComplete(
                (detail, failure) -> {
                    if (result.isCancelled() || failure instanceof TimeoutException)
                        queue.remove(pending);
                });
        return result;
    }

    VoucherDtos.Detail read(VoucherOwnerKey owner) {
        var pending = submit(owner);
        try {
            return pending.result().get(READ_TIMEOUT_MILLIS, MILLISECONDS);
        } catch (TimeoutException ex) {
            throw busy();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw busy();
        } catch (ExecutionException ex) {
            if (ex.getCause() instanceof RuntimeException failure) throw failure;
            throw new IllegalStateException(ex.getCause());
        } finally {
            if (pending.result().cancel(false)) queue.remove(pending);
        }
    }

    private void run() {
        while (!closed) {
            var batch = new ArrayList<Pending>(batchSize);
            try {
                var first = queue.take();
                batch.add(first);
                collect(batch, first.queuedAt() + batchWaitNanos);
                if (closed) fail(batch, busy());
                else queryBatch(batch);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                fail(batch, busy());
                return;
            }
        }
    }

    private void collect(List<Pending> batch, long until) throws InterruptedException {
        while (batch.size() < batchSize) {
            queue.drainTo(batch, batchSize - batch.size());
            long remaining = until - System.nanoTime();
            if (batch.size() == batchSize || remaining <= 0) return;
            var next = queue.poll(remaining, NANOSECONDS);
            if (next == null) return;
            batch.add(next);
        }
    }

    private void queryBatch(List<Pending> batch) {
        batch.removeIf(pending -> pending.result().isDone());
        if (batch.isEmpty()) return;
        try {
            var owners = batch.stream().map(Pending::owner).distinct().toList();
            var results = query.apply(owners);
            for (var pending : batch) {
                pending.result().complete(results.get(pending.owner()));
            }
        } catch (RuntimeException failure) {
            fail(batch, failure);
        }
    }

    @Override
    public void close() {
        var pending = new ArrayList<Pending>();
        synchronized (this) {
            closed = true;
            queue.drainTo(pending);
        }
        loaders.forEach(Thread::interrupt);
        fail(pending, busy());
    }

    private static void fail(List<Pending> pending, RuntimeException failure) {
        pending.forEach(row -> row.result().completeExceptionally(failure));
    }

    private static BusinessException busy() {
        return new BusinessException(ErrorCode.SYSTEM_BUSY);
    }
}
