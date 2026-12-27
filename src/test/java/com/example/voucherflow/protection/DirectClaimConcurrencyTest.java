package com.example.voucherflow.protection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.example.voucherflow.common.BusinessException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.ArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class DirectClaimConcurrencyTest {
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();

    @Test
    void rejectsBeforeEnteringAFullTransactionAndReleasesOnFailure() {
        var capacity = new DirectClaimConcurrency(true, 1, 0, metrics);
        assertThatThrownBy(() -> capacity.execute(() -> capacity.execute(() -> 1)))
                .isInstanceOf(AdmissionException.class);
        assertThat(capacity.execute(() -> 2)).isEqualTo(2);
    }

    @Test
    void rejectsOutOfRangeWaitSettings() {
        for (int wait : new int[] {-1, 11}) {
            assertThatThrownBy(() -> new DirectClaimConcurrency(true, 1, wait, metrics))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        for (int burst : new int[] {-1, 501}) {
            assertThatThrownBy(() -> new DirectClaimConcurrency(true, 1, 5, metrics, true, burst))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void zeroBurstWaitRetainsTheOriginalImmediateRejection() {
        var capacity = new DirectClaimConcurrency(true, 1, 0, metrics, true, 0);
        assertThatThrownBy(() -> capacity.execute(() -> capacity.execute(() -> 1)))
                .isInstanceOf(AdmissionException.class);
        assertThat(metrics.find("vf.claim.direct.waiting").gauge()).isNull();
    }

    @ParameterizedTest
    @CsvSource({"1,1,200", "8,6,200", "1,2,500", "8,16,500"})
    void burstWaitBoundsTheQueueAndRejectsOverflowBeforeAnyWaiterTimesOut(int slots, int limit, int waitMs)
            throws Exception {
        var capacity = new DirectClaimConcurrency(true, slots, 0, metrics, true, waitMs);
        var waiting = metrics.get("vf.claim.direct.waiting").gauge();
        var queued = new ArrayList<Future<Integer>>();
        try (var executor = Executors.newFixedThreadPool(limit)) {
            var rejected = withSlotsHeld(capacity, slots, () -> {
                for (int i = 0; i < limit; i++) queued.add(executor.submit(() -> capacity.execute(() -> 42)));
                await().pollInSameThread().pollInterval(1, TimeUnit.MILLISECONDS)
                        .atMost(2, TimeUnit.SECONDS).until(() -> waiting.value() == limit);
                try {
                    capacity.execute(() -> 0);
                    throw new AssertionError("Overflow entered a transaction");
                } catch (AdmissionException overflow) {
                    return overflow;
                }
            });
            assertThat(rejected.status()).isEqualTo(429);
            assertThat(rejected.scope()).isEqualTo("concurrency");
            // If overflow also waited until the deadline, the original waiters could not all succeed.
            for (var claim : queued) assertThat(claim.get(2, TimeUnit.SECONDS)).isEqualTo(42);
        }
        assertThat(waiting.value()).isZero();
        assertThat(metrics.get("vf.claim.direct.wait.granted").counter().count()).isEqualTo(limit);
    }

    private static <T> T withSlotsHeld(DirectClaimConcurrency capacity, int remaining, Supplier<T> action) {
        if (remaining == 0) return action.get();
        return capacity.execute(() -> withSlotsHeld(capacity, remaining - 1, action));
    }

    @Test
    void burstTimeoutReleasesItsQueueSlotWithoutGrantingAPermit() {
        var capacity = new DirectClaimConcurrency(true, 1, 0, metrics, true, 1);
        var waiting = metrics.get("vf.claim.direct.waiting").gauge();
        capacity.execute(() -> {
            assertThatThrownBy(() -> capacity.execute(() -> 1)).isInstanceOf(AdmissionException.class);
            assertThat(waiting.value()).isZero();
            assertThatThrownBy(() -> capacity.execute(() -> 1)).isInstanceOf(AdmissionException.class);
            return null;
        });
        assertThat(capacity.execute(() -> 42)).isEqualTo(42);
        assertThat(metrics.get("vf.claim.direct.wait.granted").counter().count()).isZero();
    }

    @Test
    void interruptingAQueuedClaimReleasesOnlyItsWaitingSlot() {
        var capacity = new DirectClaimConcurrency(true, 1, 0, metrics, true, 200);
        var waiting = metrics.get("vf.claim.direct.waiting").gauge();
        try (var executor = Executors.newSingleThreadExecutor()) {
            capacity.execute(() -> {
                var queued = executor.submit(() -> capacity.execute(() -> 1));
                await().pollInSameThread().pollInterval(1, TimeUnit.MILLISECONDS)
                        .atMost(2, TimeUnit.SECONDS).until(() -> waiting.value() == 1);
                assertThat(queued.cancel(true)).isTrue();
                await().pollInSameThread().pollInterval(1, TimeUnit.MILLISECONDS)
                        .atMost(2, TimeUnit.SECONDS).until(() -> waiting.value() == 0);
                assertThatThrownBy(() -> capacity.execute(() -> 1)).isInstanceOf(AdmissionException.class);
                return null;
            });
        }
        assertThat(capacity.execute(() -> 42)).isEqualTo(42);
        assertThat(metrics.get("vf.claim.direct.wait.granted").counter().count()).isZero();
    }

    @Test
    void recoveryReadsKeepTheirShortDeadlineWhenBurstWaitingIsEnabled() {
        var capacity = new DirectClaimConcurrency(true, 1, 0, metrics, true, 200);
        BoundedSingleFlight<Integer, Integer> recovery = capacity.recoveryGate();
        recovery.load(1, () -> recovery.load(2, () -> {
            long start = System.nanoTime();
            try {
                recovery.load(3, () -> 3);
                throw new AssertionError("Recovery exceeded its two database permits");
            } catch (BusinessException rejected) {
                assertThat(System.nanoTime() - start).isLessThan(TimeUnit.MILLISECONDS.toNanos(150));
            }
            return 2;
        }));
        assertThat(recovery.load(3, () -> 3)).isEqualTo(3);
    }

    @Test
    void acceptsAWaitingClaimOnlyAfterThePreviousOneLeaves() throws Exception {
        // Synchronize at the failed first attempt so this test does not race a 10 ms deadline.
        var contended = new CountDownLatch(1);
        var released = new CountDownLatch(1);
        var registry = mock(MeterRegistry.class);
        var counter = mock(Counter.class);
        when(registry.counter("vf.claim.direct.contended")).thenReturn(counter);
        when(registry.counter("vf.claim.direct.wait.granted")).thenReturn(metrics.counter("vf.claim.direct.wait.granted"));
        doAnswer(call -> {
            contended.countDown();
            assertThat(released.await(2, TimeUnit.SECONDS)).isTrue();
            return null;
        }).when(counter).increment();
        var capacity = new DirectClaimConcurrency(true, 1, 10, registry);
        try (var executor = Executors.newSingleThreadExecutor()) {
            var waiting = capacity.execute(() -> {
                var next = executor.submit(() -> capacity.execute(() -> 42));
                org.awaitility.Awaitility.await().atMost(2, TimeUnit.SECONDS).until(() -> contended.getCount() == 0);
                assertThat(next.isDone()).isFalse();
                return next;
            });
            released.countDown();
            assertThat(waiting.get(2, TimeUnit.SECONDS)).isEqualTo(42);
            assertThat(metrics.get("vf.claim.direct.wait.granted").counter().count()).isEqualTo(1);
        }
    }

    @Test
    void timeoutAndInterruptionDoNotStartAnExtraTransactionOrLeakAPermit() {
        var capacity = new DirectClaimConcurrency(true, 1, 5, metrics);
        capacity.execute(() -> {
            assertThatThrownBy(() -> capacity.execute(() -> 1)).isInstanceOf(AdmissionException.class);
            Thread.currentThread().interrupt();
            try {
                assertThatThrownBy(() -> capacity.execute(() -> 1)).isInstanceOf(BusinessException.class);
                assertThat(Thread.currentThread().isInterrupted()).isTrue();
            } finally {
                Thread.interrupted();
            }
            assertThatThrownBy(() -> capacity.execute(() -> 1)).isInstanceOf(AdmissionException.class);
            return null;
        });
        assertThat(capacity.execute(() -> 2)).isEqualTo(2);
        assertThat(metrics.get("vf.claim.direct.wait.granted").counter().count()).isZero();
    }
}
