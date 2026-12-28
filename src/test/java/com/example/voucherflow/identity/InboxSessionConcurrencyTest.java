package com.example.voucherflow.identity;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import java.io.IOException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

class InboxSessionConcurrencyTest {
    private final InboxSession filter = new InboxSession();
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();

    @Test
    void fullGateLeavesResultReadsFreeAndMarksLatePostsForReceiptRecovery() throws Exception {
        filter.requestReuse = true;
        filter.limitClaims(1, metrics);
        var release = new CountDownLatch(1);
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var holder = holdClaim(clients, release);
            try {
                filter.doFilter(
                        new MockHttpServletRequest("GET", "/api/me/claims/1/wait"),
                        new MockHttpServletResponse(),
                        (req, res) -> {
                            assertThat(InboxSession.saturated()).isFalse();
                            assertThat(active()).isOne();
                        });
                filter.doFilter(
                        new MockHttpServletRequest("POST", "/api/clerk/redemptions"),
                        new MockHttpServletResponse(),
                        (req, res) -> {
                            assertThat(InboxSession.saturated()).isFalse();
                            assertThat(active()).isOne();
                        });
                assertThat(saturatedCount()).isZero();

                long start = System.nanoTime();
                post(
                        (req, res) -> {
                            assertThat(System.nanoTime() - start)
                                    .isGreaterThanOrEqualTo(MILLISECONDS.toNanos(200));
                            assertThat(InboxSession.saturated()).isTrue();
                            assertThat(active()).isOne();
                        });
                assertThat(InboxSession.saturated()).isFalse();
                assertThat(saturatedCount()).isOne();
                // A saturated caller never acquired a permit and must not release the holder's
                // permit.
                assertThat(active()).isOne();
                assertThatThrownBy(
                                () ->
                                        post(
                                                (req, res) -> {
                                                    assertThat(InboxSession.saturated()).isTrue();
                                                    throw new ServletException("recovery failed");
                                                }))
                        .isInstanceOf(ServletException.class)
                        .hasMessage("recovery failed");
                assertThat(InboxSession.saturated()).isFalse();
                assertThat(saturatedCount()).isEqualTo(2);
                assertThat(active()).isOne();
            } finally {
                release.countDown();
            }
            holder.get(3, SECONDS);
        }
        assertThat(active()).isZero();
    }

    @Test
    void escalatesOnlyWhenPermitContentionAndPressureCoincide() {
        assertThat(InboxSession.pressureLevel(80, 160, 0)).isZero();
        assertThat(InboxSession.pressureLevel(79, 160, 0)).isOne();
        assertThat(InboxSession.pressureLevel(40, 160, MILLISECONDS.toNanos(120))).isOne();
        assertThat(InboxSession.pressureLevel(39, 160, 0)).isOne();
        assertThat(InboxSession.pressureLevel(0, 160, MILLISECONDS.toNanos(50) - 1)).isOne();
        assertThat(InboxSession.pressureLevel(0, 160, MILLISECONDS.toNanos(50))).isEqualTo(2);
        assertThat(InboxSession.pressureLevel(39, 160, MILLISECONDS.toNanos(199))).isEqualTo(2);
    }

    @Test
    void balancedSignalsPressureWithoutLeakingTheAcquiredPermitOrReportingATimeout()
            throws Exception {
        filter.feedbackPolicy = "balanced";
        filter.limitClaims(2, metrics);
        var release = new CountDownLatch(1);
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var holder = holdClaim(clients, release);
            try {
                assertThatThrownBy(
                                () ->
                                        post(
                                                (req, res) -> {
                                                    assertThat(active()).isEqualTo(2);
                                                    assertThat(InboxSession.saturated()).isFalse();
                                                    assertThat(InboxSession.pressure()).isOne();
                                                    throw new IOException("lookup failed");
                                                }))
                        .isInstanceOf(IOException.class);
                assertThat(active()).isOne();
                assertThat(metrics.get("vf.claim.ingress.early").counter().count()).isOne();
                assertThat(saturatedCount()).isZero();
                filter.doFilter(
                        new MockHttpServletRequest("GET", "/api/me/claims/1/wait"),
                        new MockHttpServletResponse(),
                        (req, res) -> assertThat(InboxSession.saturated()).isFalse());
                filter.feedbackPolicy = "legacy";
                post((req, res) -> assertThat(InboxSession.pressure()).isZero());
            } finally {
                release.countDown();
            }
            holder.get(3, SECONDS);
        }
        filter.feedbackPolicy = "balanced";
        post((req, res) -> assertThat(InboxSession.pressure()).isZero());
        assertThat(active()).isZero();
    }

    @Test
    void queuedClaimsReceiveTheReturnedPermitInArrivalOrder() throws Exception {
        filter.limitClaims(1, metrics);
        var release = new CountDownLatch(1);
        var order = new ConcurrentLinkedQueue<Integer>();
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var holder = holdClaim(clients, release);
            Future<?> first;
            Future<?> second;
            try {
                first =
                        clients.submit(
                                () -> {
                                    post((req, res) -> order.add(1));
                                    return null;
                                });
                awaitWaiting(1);
                second =
                        clients.submit(
                                () -> {
                                    post((req, res) -> order.add(2));
                                    return null;
                                });
                awaitWaiting(2);
            } finally {
                release.countDown();
            }
            holder.get(3, SECONDS);
            first.get(3, SECONDS);
            second.get(3, SECONDS);
        }
        assertThat(order).containsExactly(1, 2);
        assertThat(active()).isZero();
        assertThat(saturatedCount()).isZero();
    }

    @Test
    void aFailingHandlerReleasesItsPermit() throws Exception {
        filter.limitClaims(1, metrics);
        assertThatThrownBy(
                        () ->
                                post(
                                        (req, res) -> {
                                            assertThat(active()).isOne();
                                            throw new IOException("client disconnected");
                                        }))
                .isInstanceOf(IOException.class)
                .hasMessage("client disconnected");
        assertThat(active()).isZero();
        post((req, res) -> assertThat(InboxSession.saturated()).isFalse());
        assertThat(active()).isZero();
        assertThat(saturatedCount()).isZero();
    }

    @Test
    void zeroDisablesTheGateAndNegativeLimitsAreRejected() throws Exception {
        assertThatThrownBy(() -> filter.limitClaims(-1, metrics))
                .isInstanceOf(IllegalArgumentException.class);
        filter.limitClaims(0, metrics);
        var release = new CountDownLatch(1);
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var holder = holdClaim(clients, release);
            try {
                post((req, res) -> assertThat(InboxSession.saturated()).isFalse());
            } finally {
                release.countDown();
            }
            holder.get(3, SECONDS);
        }
        assertThat(metrics.find("vf.claim.ingress.active").gauge()).isNull();
        assertThat(metrics.find("vf.claim.ingress.saturated").counter()).isNull();
    }

    private void post(FilterChain chain) throws IOException, ServletException {
        filter.doFilter(
                new MockHttpServletRequest("POST", "/api/campaigns/1/claim"),
                new MockHttpServletResponse(),
                chain);
    }

    private Future<?> holdClaim(ExecutorService clients, CountDownLatch release)
            throws InterruptedException {
        var entered = new CountDownLatch(1);
        var holder =
                clients.submit(
                        () -> {
                            post(
                                    (req, res) -> {
                                        assertThat(InboxSession.saturated()).isFalse();
                                        entered.countDown();
                                        try {
                                            assertThat(release.await(5, SECONDS)).isTrue();
                                        } catch (InterruptedException interrupted) {
                                            Thread.currentThread().interrupt();
                                            throw new ServletException(interrupted);
                                        }
                                    });
                            return null;
                        });
        assertThat(entered.await(3, SECONDS)).isTrue();
        return holder;
    }

    private void awaitWaiting(int expected) throws InterruptedException {
        var waiting = metrics.get("vf.claim.ingress.waiting").gauge();
        long deadline = System.nanoTime() + SECONDS.toNanos(2);
        while (waiting.value() != expected && System.nanoTime() < deadline) Thread.sleep(1);
        assertThat(waiting.value()).isEqualTo(expected);
    }

    private double active() {
        return metrics.get("vf.claim.ingress.active").gauge().value();
    }

    private double saturatedCount() {
        return metrics.get("vf.claim.ingress.saturated").counter().count();
    }
}
