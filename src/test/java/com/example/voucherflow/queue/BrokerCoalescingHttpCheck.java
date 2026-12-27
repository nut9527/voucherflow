package com.example.voucherflow.queue;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.when;

import com.example.voucherflow.campaign.CampaignDtos.DraftRequest;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.infrastructure.RocketMqRuntime;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.example.voucherflow.support.SessionApi;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.http.HttpResponse.BodyHandlers;
import java.net.http.HttpTimeoutException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.testcontainers.containers.GenericContainer;
import tools.jackson.databind.ObjectMapper;

/** 显式运行。真实 HTTP、会话、Redis 预约和主库清单，只有 Broker 发送是受控替身。 */
@TestPropertySource(
        properties = {
            "voucherflow.session-store=redis",
            "voucherflow.messaging.counter-route-enabled=true",
            "voucherflow.messaging.broker-share-wait-ms=${vf.coalesce.waitMs:200}",
            "voucherflow.messaging.ticket-secret=broker-sharing-http-test-only-32-bytes"
        })
class BrokerCoalescingHttpCheck extends MySqlIntegrationTest {
    @TestConfiguration(proxyBeanMethods = false)
    static class Fixture {
        @Bean
        @ServiceConnection(name = "redis")
        GenericContainer<?> redis() {
            return new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);
        }
    }

    private static final int FOLLOWERS = 16;
    private static final int OTHERS = 4;

    private record Client(SessionApi api, long user) {}

    private record Response(int status, long elapsed, long finished) {}

    @Autowired ClaimQueueGateway gateway;
    @Autowired ClaimQueueBudget budget;
    @Autowired ClaimTickets tickets;
    @Autowired MeterRegistry metrics;
    @Autowired ObjectMapper json;
    @MockitoBean RocketMqRuntime producer;

    @Value("${voucherflow.demo-users.admin-password}")
    String adminPassword;

    @Value("${voucherflow.demo-users.user-password}")
    String userPassword;

    @Value("${voucherflow.messaging.broker-share-wait-ms}")
    int waitMs;

    @Test
    @Timeout(120)
    void compareBurstsWithIndependentCustomers() throws Exception {
        String base = "http://127.0.0.1:" + port;
        var admin = new SessionApi(base, "admin-demo", adminPassword);
        var owner = client(base, "user-demo");
        var others = new ArrayList<Client>();
        for (int i = 0; i < OTHERS; i++) {
            String name = "coalescing-" + i;
            jdbc.update(
                    """
                    INSERT INTO users(username,password_hash,role)
                    SELECT ?,password_hash,'USER' FROM users WHERE username='user-demo'
                    """,
                    name);
            others.add(client(base, name));
        }
        when(producer.ready()).thenReturn(true);
        try (var pool = Executors.newFixedThreadPool(FOLLOWERS + OTHERS + 1)) {
            // 预热连接、认证、脚本、成功和超时分支，排除第零轮。
            burst(pool, admin, owner, others, 0, 500);
            for (int round = 1; round <= 3; round++) {
                burst(pool, admin, owner, others, round, 100);
                burst(pool, admin, owner, others, round, 500);
            }
        }
    }

    private void burst(
            ExecutorService pool,
            SessionApi admin,
            Client owner,
            List<Client> others,
            int round,
            int holdMs)
            throws Exception {
        long campaign = publish(admin);
        var claim = ClaimCommand.idFor(campaign, owner.user());
        var sending = new CountDownLatch(1);
        var ack = new CountDownLatch(1);
        var sends = new AtomicInteger();
        doAnswer(
                        call -> {
                            ClaimCommand command = call.getArgument(0);
                            if (command.claimId().equals(claim)) {
                                sends.incrementAndGet();
                                sending.countDown();
                                assertThat(ack.await(10, SECONDS)).isTrue();
                            }
                            return null;
                        })
                .when(producer)
                .send(any(ClaimCommand.class));

        var same = new ArrayList<Future<Response>>();
        var other = new ArrayList<Future<Response>>();
        var ready = new CountDownLatch(FOLLOWERS + OTHERS);
        var go = new CountDownLatch(1);
        long start;
        long released;
        int peak = 0;
        var reserves = metrics.get("vf.claim.queue.reserve.time").timer();
        long before = reserves.count();
        long shared = counter("success");
        long expired = counter("timeout");
        same.add(pool.submit(() -> claim(owner, campaign)));
        try {
            assertThat(sending.await(5, SECONDS)).isTrue();
            for (int i = 0; i < FOLLOWERS + OTHERS; i++) {
                Client user = i < FOLLOWERS ? owner : others.get(i - FOLLOWERS);
                (i < FOLLOWERS ? same : other)
                        .add(
                                pool.submit(
                                        () -> {
                                            ready.countDown();
                                            assertThat(go.await(5, SECONDS)).isTrue();
                                            return claim(user, campaign);
                                        }));
            }
            assertThat(ready.await(5, SECONDS)).isTrue();
            start = System.nanoTime();
            go.countDown();
            // 两组都用固定窗口，不根据成功率调整放行时刻。
            while (System.nanoTime() - start < MILLISECONDS.toNanos(holdMs)) {
                peak = Math.max(peak, gateway.activeWaiters());
                LockSupport.parkNanos(MILLISECONDS.toNanos(1));
            }
            released = System.nanoTime();
        } finally {
            go.countDown();
            ack.countDown();
        }
        var results = collect(same);
        var independent = collect(other);
        int accepted = count(results, 202);
        int unknown = count(results, 503);
        int timeouts = count(results, 0);
        long last = independent.stream().mapToLong(Response::finished).max().orElseThrow();
        long early =
                results.stream().filter(r -> r.status() == 202 && r.finished() < released).count();
        if (round != 0) {
            System.out.printf(
                    Locale.ROOT,
                    "COALESCE_HTTP waitMs=%d round=%d holdMs=%d actualHoldMs=%.3f "
                            + "same=%d accepted=%d unknown=%d timeouts=%d p95Ms=%.3f peak=%d early=%d "
                            + "followersP95Ms=%.3f shared=%d expired=%d totalReservations=%d "
                            + "sends=%d other=%d otherAccepted=%d otherTimeouts=%d otherP95Ms=%.3f "
                            + "otherRate=%.2f waitersLeft=%d inFlightLeft=%d%n",
                    waitMs,
                    round,
                    holdMs,
                    (released - start) / 1e6,
                    results.size(),
                    accepted,
                    unknown,
                    timeouts,
                    p95(results),
                    peak,
                    early,
                    p95(results.subList(1, results.size())),
                    counter("success") - shared,
                    counter("timeout") - expired,
                    reserves.count() - before,
                    sends.get(),
                    independent.size(),
                    count(independent, 202),
                    count(independent, 0),
                    p95(independent),
                    count(independent, 202) * 1e9 / (last - start),
                    gateway.activeWaiters(),
                    gateway.inFlight());
        }
        assertThat(early).isZero();
        assertThat(sends.get()).isOne();
        assertThat(count(independent, 202)).isEqualTo(OTHERS);
        assertThat(accepted).isPositive();
        assertThat(gateway.activeWaiters()).isZero();
        assertThat(gateway.inFlight()).isZero();
        assertThat(
                        jdbc.queryForObject(
                                """
                SELECT COUNT(*) FROM broker_claim_admissions WHERE campaign_id=? AND confirmed_at IS NOT NULL
                  AND sending_token IS NULL AND sending_until IS NULL
                """,
                                Integer.class,
                                campaign))
                .isEqualTo(OTHERS + 1);
        assertThat(budget.previouslyAccepted(campaign, claim)).isTrue();
        assertThat(
                        jdbc.queryForObject(
                                "SELECT COUNT(*) FROM claim_results WHERE campaign_id=?",
                                Integer.class,
                                campaign))
                .isZero();
    }

    private long counter(String outcome) {
        var counter = metrics.find("vf.claim.queue.share." + outcome).counter();
        return counter == null ? 0 : (long) counter.count();
    }

    private Response claim(Client customer, long campaign) throws Exception {
        long begin = System.nanoTime();
        try {
            var result =
                    customer.api()
                            .exchange(
                                    "POST",
                                    "/api/campaigns/" + campaign + "/claim",
                                    null,
                                    Map.of(),
                                    BodyHandlers.ofString());
            long end = System.nanoTime();
            var body = json.readTree(result.body());
            if (result.statusCode() == 202) {
                var expected = ClaimCommand.idFor(campaign, customer.user());
                var data = body.path("data");
                assertThat(data.path("claimId").asString()).isEqualTo(expected.toString());
                assertThat(data.path("status").asString()).isEqualTo("QUEUED");
                assertThat(
                                tickets.verifies(
                                        expected, customer.user(), data.path("ticket").asString()))
                        .isTrue();
            } else {
                assertThat(result.statusCode()).isEqualTo(503);
                assertThat(body.path("code").asString()).isEqualTo("RESULT_UNKNOWN");
            }
            return new Response(result.statusCode(), end - begin, end);
        } catch (HttpTimeoutException timeout) {
            long end = System.nanoTime();
            return new Response(0, end - begin, end);
        }
    }

    private static List<Response> collect(List<Future<Response>> calls) throws Exception {
        var results = new ArrayList<Response>();
        for (var call : calls) results.add(call.get(12, SECONDS));
        return results;
    }

    private static int count(List<Response> results, int status) {
        return (int) results.stream().filter(r -> r.status() == status).count();
    }

    private static double p95(List<Response> observations) {
        return observations.stream()
                        .mapToLong(Response::elapsed)
                        .sorted()
                        .toArray()[(int) Math.ceil(observations.size() * .95) - 1]
                / 1e6;
    }

    private Client client(String base, String name) throws Exception {
        return new Client(
                new SessionApi(base, name, userPassword),
                jdbc.queryForObject("SELECT id FROM users WHERE username=?", Long.class, name));
    }

    private long publish(SessionApi admin) throws Exception {
        var now = Instant.now();
        var draft =
                new DraftRequest(
                        "同号受理",
                        "",
                        100,
                        now.minusSeconds(1),
                        now.plusSeconds(120),
                        now.plusSeconds(240),
                        FulfillmentMode.LOCAL,
                        null,
                        null,
                        null,
                        testStoreId(),
                        "饮品",
                        "到店兑换",
                        ClaimMode.QUEUED,
                        ClaimCommand.COUNTER,
                        ClaimDispatch.BROKER);
        String id = admin.call("POST", "/api/admin/campaigns", draft, 201).path("id").asString();
        admin.call("POST", "/api/admin/campaigns/" + id + "/publish", null, 200);
        return Long.parseLong(id);
    }
}
