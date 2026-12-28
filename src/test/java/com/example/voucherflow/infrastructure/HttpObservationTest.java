package com.example.voucherflow.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import com.example.voucherflow.protection.DirectClaimConcurrency;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.metrics.PoolStats;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

class HttpObservationTest {
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final HttpObservationFilter filter = new HttpObservationFilter(registry, "hot");
    private final MockHttpServletResponse response = new MockHttpServletResponse();
    private final String id = UUID.randomUUID().toString();

    @AfterEach
    void release() {
        registry.close();
        assertThat(HttpObservation.current()).isNull();
    }

    @Test
    void linksGatewayTimingsAndUsesPersistedCampaignRoute() throws Exception {
        var request = gateway("/api/campaigns/997/claim", "normal", "sql");
        var guard = new DirectClaimConcurrency(true, 1, 0, registry);
        filter.doFilter(
                request,
                response,
                (req, res) -> {
                    HttpObservation.claim(false, false);
                    HttpObservation.current().session(4_500);
                    guard.execute(
                            () -> {
                                HttpObservation.current().borrowed(13_000);
                                var tx = new HttpObservation();
                                tx.beforeCommit(null);
                                tx.afterCommit(null, null);
                                return null;
                            });
                    ((HttpServletResponse) res).setStatus(201);
                    res.flushBuffer();
                });

        assertThat(response.getHeader("X-VF-Request-Id")).isEqualTo(id);
        assertThat(response.getHeader("X-VF-App-At")).matches("[0-9]{13}");
        assertThat(response.getHeader("X-VF-App-Timing")).matches("4,[0-9]+,13,[0-9]+");
        var timer =
                registry.get("vf.http.requests")
                        .tags(
                                "entry",
                                "gateway",
                                "role",
                                "hot",
                                "operation",
                                "claim",
                                "route",
                                "normal",
                                "channel",
                                "direct")
                        .timer();
        assertThat(timer.count()).isOne();
        assertThat(timer.takeSnapshot().percentileValues())
                .extracting(v -> v.percentile())
                .containsExactly(.95, .99);
        assertThat(registry.get("vf.http.failures").counter().count()).isZero();
        assertThat(registry.getMeters())
                .noneMatch(
                        m ->
                                m.getId().toString().contains("997")
                                        || m.getId().toString().contains(id));
    }

    @Test
    void recordsBatchTimingsBeforeCompletingTheResponseAndKeepsPoolMetrics() throws Exception {
        var request = gateway("/api/campaigns/501/claim", "hot", "unknown");
        try (var pool = new HikariDataSource()) {
            HttpConnectionMetrics.bind(pool, registry);
            var tracker =
                    pool.getMetricsTrackerFactory().create("http-requests", mock(PoolStats.class));
            filter.doFilter(
                    request,
                    response,
                    (req, res) -> {
                        HttpObservation.claim(true, true);
                        var pending = HttpObservation.current();
                        try (var batch = HttpObservation.batch()) {
                            tracker.recordConnectionAcquiredNanos(21_111);
                            tracker.recordConnectionAcquiredNanos(9_000);
                            var tx = new HttpObservation();
                            tx.beforeCommit(null);
                            tx.afterCommit(null, null);
                            batch.copyTo(pending);
                            batch.copyTo(null);
                        }
                        assertThat(HttpObservation.current()).isSameAs(pending);
                    });
            assertThat(registry.get("hikaricp.connections.acquire").timer().count()).isEqualTo(2);
            assertThat(response.getHeader("X-VF-App-Timing")).matches("-1,-1,30,[0-9]+");
            assertThat(registry.get("vf.http.requests").tag("channel", "sql").timer().count())
                    .isOne();
            tracker.close();
        }
    }

    @Test
    void waitsUntilAsyncCompletionAndCountsARejectionOnce() throws Exception {
        var request = gateway("/api/me/claims/" + id + "/wait", "recovery", "broker");
        request.setAsyncSupported(true);
        filter.doFilter(request, response, (req, res) -> req.startAsync(req, res));
        assertThat(HttpObservation.current()).isNull();
        assertThat(registry.find("vf.http.requests").timer()).isNull();
        response.setStatus(429);
        request.getAsyncContext().complete();
        assertThat(
                        registry.get("vf.http.requests")
                                .tags("operation", "wait", "channel", "broker")
                                .timer()
                                .count())
                .isOne();
        assertThat(registry.get("vf.http.failures").tag("route", "recovery").counter().count())
                .isOne();
    }

    @Test
    void rejectsArbitraryLabelsAndObservesExceptionsBeforeAStatusIsWritten() {
        var request = gateway("/api/auth/me", "raw-campaign-id", "raw-customer-id");
        assertThatThrownBy(
                        () ->
                                filter.doFilter(
                                        request,
                                        response,
                                        (req, res) -> {
                                            throw new IOException("client disconnected");
                                        }))
                .isInstanceOf(IOException.class);
        assertThat(response.getHeader("X-VF-Request-Id")).isNotEqualTo(id);
        assertThat(response.getHeader("X-VF-App-Timing")).isNull();
        assertThat(
                        registry.get("vf.http.failures")
                                .tags("entry", "direct", "route", "direct", "channel", "other")
                                .counter()
                                .count())
                .isOne();
    }

    @Test
    void excludesHealthAndMetricsRequests() throws Exception {
        var request = new MockHttpServletRequest("GET", "/actuator/metrics");
        filter.doFilter(
                request, response, (req, res) -> assertThat(HttpObservation.current()).isNull());
        assertThat(registry.getMeters())
                .extracting(m -> m.getId().getName())
                .containsExactly("vf.store.capacity.errors");
        assertThat(registry.get("vf.store.capacity.errors").counter().count()).isZero();
    }

    @Test
    void storeFeedbackDistinguishesCapacityFromBusinessAndSqlRejections() throws Exception {
        var errors = registry.get("vf.store.capacity.errors").counter();
        for (int status : new int[] {409, 429, 503}) {
            filter.doFilter(
                    gateway("/api/campaigns/1/claim", "normal", "direct"),
                    new MockHttpServletResponse(),
                    (req, res) -> {
                        HttpObservation.claim(false, false);
                        ((HttpServletResponse) res).setStatus(status);
                    });
        }
        filter.doFilter(
                gateway("/api/campaigns/2/claim", "hot", "sql"),
                response,
                (req, res) -> {
                    HttpObservation.claim(true, true);
                    ((HttpServletResponse) res).setStatus(429);
                });
        assertThat(errors.count()).isEqualTo(2);
    }

    private MockHttpServletRequest gateway(String path, String route, String channel) {
        var request = new MockHttpServletRequest(path.endsWith("/claim") ? "POST" : "GET", path);
        request.addHeader("X-VF-Route", route);
        request.addHeader("X-VF-Request-Id", id);
        request.addHeader("X-VF-Channel", channel);
        request.addHeader("X-VF-Gateway-At", Long.toString(System.currentTimeMillis()));
        return request;
    }
}
