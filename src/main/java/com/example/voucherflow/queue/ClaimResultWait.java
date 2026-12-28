package com.example.voucherflow.queue;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.queue.ClaimDecisions.Result;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;

@Service
final class ClaimResultWait {
    static final long TIMEOUT_MILLIS = 1_500;
    private static final long RECHECK_MILLIS = 1_250;

    private final ClaimDecisions decisions;
    private final ClaimStatusCache cache;
    private final ClaimResultWaiters waiters;
    private final ClaimResultDetails details;
    private final ThreadPoolExecutor reads;
    private final ScheduledThreadPoolExecutor deadlines;
    private final Counter saturated;
    private final Counter originUnavailable;
    private final Timer callbackDelay;
    private final Timer queueDelay;
    private final Counter timeouts;
    private final Counter rechecks;
    private final Counter readyReads;
    private final Counter detailTimeout;

    ClaimResultWait(
            ClaimDecisions decisions,
            ClaimStatusCache cache,
            ClaimResultWaiters waiters,
            ClaimResultDetails details,
            MeterRegistry metrics,
            @Value("${voucherflow.messaging.result-wait-read-threads:8}") int threads,
            @Value("${voucherflow.messaging.result-wait-read-queue:256}") int queueSize) {
        this.decisions = decisions;
        this.cache = cache;
        this.waiters = waiters;
        this.details = details;
        this.reads =
                new ThreadPoolExecutor(
                        threads,
                        threads,
                        0,
                        MILLISECONDS,
                        new ArrayBlockingQueue<>(queueSize),
                        Thread.ofPlatform().daemon().name("claim-result-read-", 0).factory());
        this.deadlines =
                new ScheduledThreadPoolExecutor(
                        1,
                        Thread.ofPlatform().daemon().name("claim-result-deadline-", 0).factory());
        deadlines.setRemoveOnCancelPolicy(true);
        this.saturated = metrics.counter("vf.claim.result.wait.read.saturated");
        this.originUnavailable = metrics.counter("vf.claim.result.wait.origin.unavailable");
        this.callbackDelay = metrics.timer("vf.claim.result.wait.callback.delay");
        this.queueDelay = metrics.timer("vf.claim.result.wait.queue.delay");
        this.timeouts = metrics.counter("vf.claim.result.wait.timeout");
        this.rechecks = metrics.counter("vf.claim.result.wait.recheck");
        this.readyReads = metrics.counter("vf.claim.result.wait.inline");
        this.detailTimeout = metrics.counter("vf.claim.result.wait.detail.timeout");
        metrics.gauge(
                "vf.claim.result.wait.read.active", reads, ThreadPoolExecutor::getActiveCount);
        metrics.gauge(
                "vf.claim.result.wait.read.queued", reads, executor -> executor.getQueue().size());
    }

    Optional<ClaimResultView> ready(UUID id, long userId, boolean includeVoucher) {
        return cache.cachedTerminal(id, userId)
                .map(
                        decision -> {
                            var value = details.response(id, userId, decision, includeVoucher);
                            readyReads.increment();
                            return value;
                        });
    }

    Request request(
            UUID claimId,
            long userId,
            boolean includeVoucher,
            Consumer<ClaimResultView> result,
            Consumer<RuntimeException> error) {
        return new Request(claimId, userId, includeVoucher, result, error);
    }

    @PreDestroy
    void shutdown() {
        deadlines.shutdownNow();
        reads.shutdownNow();
    }

    static Result queued(UUID claimId) {
        return new Result(claimId.toString(), "QUEUED", null, null, null);
    }

    static boolean pending(String status) {
        return "QUEUED".equals(status) || "PROCESSING".equals(status);
    }

    final class Request implements AutoCloseable {
        private final UUID id;
        private final long userId;
        private final boolean includeVoucher;
        private final Consumer<ClaimResultView> result;
        private final Consumer<RuntimeException> error;
        private final long recheckAt = System.nanoTime() + MILLISECONDS.toNanos(RECHECK_MILLIS);
        private final AtomicBoolean completing = new AtomicBoolean();
        private volatile boolean closed;
        private volatile Result lastPending;
        private ClaimResultWaiters.Registration registration;
        private ScheduledFuture<?> deadline;
        private CompletableFuture<ClaimResultView> pendingDetail;

        Request(
                UUID id,
                long userId,
                boolean includeVoucher,
                Consumer<ClaimResultView> result,
                Consumer<RuntimeException> error) {
            this.id = id;
            this.userId = userId;
            this.includeVoucher = includeVoucher;
            this.result = result;
            this.error = error;
            this.lastPending = queued(id);
        }

        void start() {
            enqueue(this::begin);
        }

        void startAfterCacheMiss() {
            enqueue(cache.enabled() ? this::subscribe : this::begin);
        }

        private void begin() {
            if (check(!cache.enabled())) return;
            subscribe();
        }

        private void subscribe() {
            ClaimResultWaiters.Registration registered;
            synchronized (this) {
                if (closed) return;
                registered = waiters.register(id, () -> enqueue(() -> check(true))).orElse(null);
                registration = registered;
                if (registered != null) {
                    deadline =
                            deadlines.schedule(
                                    () ->
                                            enqueue(
                                                    () -> {
                                                        rechecks.increment();
                                                        check(true);
                                                    }),
                                    Math.max(0, recheckAt - System.nanoTime()),
                                    NANOSECONDS);
                }
            }
            if (registered == null) {
                finishPending();
                return;
            }

            // 覆盖首次查询与登记之间发生的提交。瞬态缓存不会挡住唤醒或到期时的主库复核。
            if (check(!cache.enabled())) return;
            registered.signal().thenRun(() -> enqueue(() -> check(true)));
        }

        private boolean check(boolean authoritative) {
            if (closed || completing.get()) return true;
            var found = cache.cachedTerminal(id, userId);
            if (found.isEmpty() && authoritative) found = loadFromOrigin();
            if (found.isEmpty()) return false;
            if (pending(found.get().status())) {
                lastPending = found.get();
                return false;
            }
            if (completing.compareAndSet(false, true)) {
                if (includeVoucher
                        && details.asyncWait()
                        && "FULFILLED".equals(found.get().status())) {
                    readDetail(found.get());
                } else {
                    finish(details.response(id, userId, found.get(), includeVoucher));
                }
            }
            return true;
        }

        private synchronized void readDetail(Result decision) {
            if (closed) return;
            pendingDetail = details.readAsync(id, userId, decision);
            pendingDetail.whenComplete(this::onDetail);
        }

        // 回源结束后才派发响应。状态读取线程在合批和借连接期间可处理其他领取号。
        private void onDetail(ClaimResultView value, Throwable failure) {
            if (closed) return;
            long queuedAt = System.nanoTime();
            Runnable callback =
                    () -> {
                        if (closed) return;
                        callbackDelay.record(System.nanoTime() - queuedAt, NANOSECONDS);
                        if (failure == null) {
                            finish(value);
                            return;
                        }
                        var cause =
                                failure instanceof CompletionException
                                        ? failure.getCause()
                                        : failure;
                        if (cause instanceof TimeoutException) {
                            detailTimeout.increment();
                            fail(new BusinessException(ErrorCode.SYSTEM_BUSY));
                        } else {
                            fail(
                                    cause instanceof RuntimeException ex
                                            ? ex
                                            : new IllegalStateException(cause));
                        }
                    };
            try {
                reads.execute(callback);
            } catch (RejectedExecutionException rejected) {
                saturated.increment();
                // 队满时直接交付已有结果，此时已归还数据库连接和回源额度。
                callback.run();
            }
        }

        private Optional<Result> loadFromOrigin() {
            try {
                return cache.loadForWait(id, userId, () -> decisions.find(id, userId));
            } catch (DataAccessException ex) {
                originUnavailable.increment();
            } catch (BusinessException ex) {
                if (ex.code() != ErrorCode.SYSTEM_BUSY) throw ex;
                originUnavailable.increment();
            }
            return Optional.empty();
        }

        private void enqueue(Runnable read) {
            if (closed) return;
            long queuedAt = System.nanoTime();
            try {
                reads.execute(
                        () -> {
                            if (closed) return;
                            queueDelay.record(System.nanoTime() - queuedAt, NANOSECONDS);
                            try {
                                read.run();
                            } catch (RuntimeException ex) {
                                fail(ex);
                            }
                        });
            } catch (RejectedExecutionException ex) {
                saturated.increment();
                if (!completing.get()) finishPending();
            }
        }

        synchronized void timedOut() {
            if (closed) return;
            timeouts.increment();
            finishPending();
        }

        private void finishPending() {
            finish(new ClaimResultView(lastPending, null));
        }

        private synchronized void finish(ClaimResultView value) {
            if (release()) result.accept(value);
        }

        private synchronized void fail(RuntimeException failure) {
            if (release()) error.accept(failure);
        }

        @Override
        public void close() {
            release();
        }

        private synchronized boolean release() {
            if (closed) return false;
            closed = true;
            if (deadline != null) deadline.cancel(false);
            if (registration != null) registration.close();
            if (pendingDetail != null) pendingDetail.cancel(false);
            return true;
        }
    }
}
