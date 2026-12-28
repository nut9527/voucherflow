package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.voucherflow.campaign.CampaignDtos.DraftRequest;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.example.voucherflow.support.SessionApi;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.containers.GenericContainer;
import tools.jackson.databind.ObjectMapper;

/**
 * Real HTTP, Redis sessions and MySQL transactions, with the usual three-second request timeout.
 */
@TestPropertySource(
        properties = {
            "voucherflow.session-store=redis",
            "voucherflow.inventory.local-buckets=1",
            "voucherflow.inventory.unit-pool-publication-enabled=true",
            "voucherflow.messaging.inbox-producer-enabled=true",
            "voucherflow.messaging.inbox-route-enabled=true",
            "voucherflow.messaging.inbox-batch-lookup=true",
            "voucherflow.messaging.inbox-capacity-per-campaign=4",
            "voucherflow.messaging.ticket-secret=isolated-inbox-timeout-recovery-only-32-bytes",
            "voucherflow.messaging.status-cache-enabled=true",
            "voucherflow.messaging.result-voucher-batch-size=16"
        })
class ClaimInboxTimeoutRecoveryIT extends MySqlIntegrationTest {
    enum Scenario {
        QUEUE_FULL,
        WITHDRAWN,
        LATE_COMMIT
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class TestPeers {
        @Bean
        @ServiceConnection(name = "redis")
        GenericContainer<?> redis() {
            return new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);
        }

        @Bean
        HoldInsert holdInsert() {
            return new HoldInsert();
        }
    }

    // Hold only the chosen campaign after the real INSERT, while the writer still owns the
    // transaction.
    @Intercepts(
            @Signature(
                    type = Executor.class,
                    method = "update",
                    args = {MappedStatement.class, Object.class}))
    static final class HoldInsert implements Interceptor {
        record Gate(long campaign, Semaphore inserted, CountDownLatch release) {
            Gate(long campaign) {
                this(campaign, new Semaphore(0), new CountDownLatch(1));
            }
        }

        volatile Gate gate;

        @Override
        public Object intercept(Invocation call) throws Throwable {
            Object result = call.proceed();
            Gate active = gate;
            if (active != null
                    && ((MappedStatement) call.getArgs()[0])
                            .getId()
                            .equals(ClaimInboxAdmissionMapper.class.getName() + ".insert")
                    && ((Map<?, ?>) call.getArgs()[1])
                            .get("campaignId")
                            .equals(active.campaign())) {
                active.inserted().release();
                if (!active.release().await(20, TimeUnit.SECONDS))
                    throw new IllegalStateException("Test did not release inbox insert");
            }
            return result;
        }
    }

    @Autowired HoldInsert hold;
    @Autowired ClaimInboxAdmission admission;
    @Autowired ClaimInboxProcessor processor;
    @Autowired ClaimQueueProperties config;
    @Autowired MeterRegistry metrics;
    @Autowired ObjectMapper json;

    @Value("${voucherflow.demo-users.user-password}")
    String userPassword;

    @Value("${voucherflow.demo-users.admin-password}")
    String adminPassword;

    @ParameterizedTest
    @EnumSource(Scenario.class)
    void retryFindsOnlyTheOwnersOriginalClaim(Scenario path) throws Exception {
        assertThat(config.requestTimeout()).isEqualTo(Duration.ofSeconds(3));
        String base = "http://127.0.0.1:" + port;
        var admin = new SessionApi(base, "admin-demo", adminPassword);
        var user = new SessionApi(base, "user-demo", userPassword);
        long campaign = publish(admin);
        long owner =
                jdbc.queryForObject("SELECT id FROM users WHERE username='user-demo'", Long.class);
        String id = ClaimCommand.idFor(campaign, owner).toString();
        String post = "/api/campaigns/" + campaign + "/claim";
        String query = "/api/me/claims/by-campaign/" + campaign + "?includeVoucher=true";

        if (path == Scenario.LATE_COMMIT) {
            var gate = new HoldInsert.Gate(campaign);
            hold.gate = gate;
            try {
                verifyFirstResponse(path, user, post, query, campaign);
                assertThat(gate.inserted().tryAcquire())
                        .as("writer owns the uncommitted row")
                        .isTrue();
                // A negative primary lookup is temporary. Retry while the first insert is still
                // invisible.
                verifyFirstResponse(path, user, post, query, campaign);
                assertThat(gate.inserted().availablePermits())
                        .as("no second writer for a joined retry")
                        .isZero();
            } finally {
                hold.gate = null;
                gate.release().countDown();
            }
            await().atMost(Duration.ofSeconds(5))
                    .until(() -> admission.previouslyAccepted(campaign, owner));
        } else {
            holdWriters(path, publish(admin), user, post, query, campaign);
            assertThat(admission.previouslyAccepted(campaign, owner)).isFalse();
            assertThat(processor.process(campaign, 24)).isZero();
            assertLedger(campaign, 0, 0);
            assertThat(user.call("POST", post, null, 202).path("claimId").asString()).isEqualTo(id);
        }

        assertLedger(campaign, 1, 0);
        assertThat(
                        jdbc.queryForObject(
                                """
                SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=? AND user_id=? AND claim_id=? AND status='PENDING'
                """,
                                Long.class,
                                campaign,
                                owner,
                                id))
                .isOne();
        var pending = user.call("GET", query, null, 200);
        assertThat(pending.path("claimId").asString()).isEqualTo(id);
        assertThat(pending.path("status").asString()).isEqualTo("QUEUED");
        assertThat(pending.has("voucher")).isFalse();
        assertThat(user.call("POST", post, null, 202).path("claimId").asString()).isEqualTo(id);
        assertThat(processor.process(campaign, 24)).isOne();
        var result = user.call("GET", query, null, 200);
        assertThat(result.path("claimId").asString()).isEqualTo(id);
        assertThat(result.path("status").asString()).isEqualTo("FULFILLED");
        var voucher = result.path("voucher");
        assertThat(voucher.path("redemptionCode").asString().isBlank()).isFalse();
        assertThat(
                        jdbc.queryForObject(
                                """
                SELECT COUNT(*) FROM user_vouchers v JOIN fulfillment_orders o ON o.id=v.order_id
                WHERE v.campaign_id=? AND o.campaign_id=v.campaign_id AND v.user_id=? AND o.user_id=v.user_id
                AND v.store_id=? AND v.status='UNUSED' AND o.status='FULFILLED'
                AND v.id=? AND v.order_id=? AND v.redemption_code=?
                """,
                                Long.class,
                                campaign,
                                owner,
                                testStoreId(),
                                voucher.path("id").asString(),
                                voucher.path("orderId").asString(),
                                voucher.path("redemptionCode").asString()))
                .isOne();

        user.call("POST", "/api/auth/logout", null, 200);
        user.call("GET", query, null, 401);
        String other = "other-timeout-" + campaign;
        jdbc.update(
                "INSERT INTO users(username,password_hash,role) SELECT ?,password_hash,role FROM users WHERE id=?",
                other,
                owner);
        var stranger = new SessionApi(base, other, userPassword);
        stranger.call("GET", query + "&userId=" + owner, null, 404);
        stranger.call("GET", "/api/me/claims/" + id + "?includeVoucher=true", null, 404);

        var fresh = new SessionApi(base, "user-demo", userPassword);
        assertThat(fresh.call("GET", query, null, 200).path("voucher").equals(voucher)).isTrue();
        assertThat(fresh.call("POST", post, null, 202).path("claimId").asString()).isEqualTo(id);
        assertThat(processor.process(campaign, 24)).isZero();
        assertThat(fresh.call("GET", query, null, 200).path("voucher").equals(voucher)).isTrue();
        assertLedger(campaign, 1, 1);
    }

    private void verifyFirstResponse(
            Scenario path, SessionApi user, String post, String query, long campaign)
            throws Exception {
        var full =
                metrics.get("vf.claim.inbox.admission.rejected")
                        .tag("reason", "queue_full")
                        .counter();
        var withdrawn = metrics.get("vf.claim.inbox.admission.withdrawn").counter();
        double beforeFull = full.count(), beforeWithdrawn = withdrawn.count();
        var first = user.exchange("POST", post, null, Map.of(), BodyHandlers.ofString());
        assertThat(first.statusCode()).isEqualTo(path == Scenario.QUEUE_FULL ? 429 : 503);
        var error = json.readTree(first.body());
        assertThat(error.path("code").asString())
                .isEqualTo(path == Scenario.QUEUE_FULL ? "RATE_LIMITED" : "RESULT_UNKNOWN");
        assertThat(error.path("data").has("ticket")).isFalse();
        if (path == Scenario.QUEUE_FULL)
            assertThat(first.headers().firstValue("Retry-After")).contains("1");
        assertThat(full.count() - beforeFull).isEqualTo(path == Scenario.QUEUE_FULL ? 1 : 0);
        if (path != Scenario.QUEUE_FULL)
            assertThat(withdrawn.count() - beforeWithdrawn)
                    .isEqualTo(path == Scenario.WITHDRAWN ? 1 : 0);
        assertLedger(campaign, 0, 0);
        var absent = user.exchange("GET", query, null, Map.of(), BodyHandlers.ofString());
        assertThat(absent.statusCode()).isEqualTo(404);
        assertThat(absent.headers().firstValue("Retry-After")).contains("1");
        assertThat(absent.headers().firstValue("Cache-Control")).contains("no-store, private");
        assertThat(json.readTree(absent.body()).path("code").asString()).isEqualTo("NOT_FOUND");
    }

    // A separate campaign occupies all four writers and optionally all 256 places in the real
    // queue.
    private void holdWriters(
            Scenario path,
            long background,
            SessionApi user,
            String post,
            String query,
            long campaign)
            throws Exception {
        int queued = path == Scenario.QUEUE_FULL ? 256 : 0;
        String prefix = "load-" + background + "-";
        jdbc.batchUpdate(
                """
                INSERT INTO users(username,password_hash,role)
                SELECT ?,password_hash,role FROM users WHERE username='user-demo'
                """,
                IntStream.range(0, 4 + queued).mapToObj(i -> new Object[] {prefix + i}).toList());
        var users =
                jdbc.queryForList(
                        "SELECT id FROM users WHERE username LIKE ? ORDER BY id",
                        Long.class,
                        prefix + "%");
        assertThat(users).hasSize(4 + queued);
        var depth = metrics.get("vf.claim.inbox.admission.queue.depth").gauge();
        var gate = new HoldInsert.Gate(background);
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var jobs = new ArrayList<Future<ErrorCode>>();
            hold.gate = gate;
            try {
                for (long id : users) {
                    jobs.add(
                            clients.submit(
                                    () -> {
                                        try {
                                            admission.submit(background, id);
                                            return null;
                                        } catch (BusinessException failure) {
                                            return failure.code();
                                        }
                                    }));
                    // Let each writer start its own transaction before submitting the next request.
                    if (jobs.size() <= 4)
                        assertThat(gate.inserted().tryAcquire(5, TimeUnit.SECONDS)).isTrue();
                }
                await().atMost(Duration.ofSeconds(2)).until(() -> depth.value() == queued);
                verifyFirstResponse(path, user, post, query, campaign);
                // Background callers time out while the four actual inserts remain uncommitted.
                for (var job : jobs)
                    assertThat(job.get(8, TimeUnit.SECONDS)).isEqualTo(ErrorCode.RESULT_UNKNOWN);
                assertThat(depth.value()).isZero();
            } finally {
                hold.gate = null;
                gate.release().countDown();
            }
        }
        await().atMost(Duration.ofSeconds(5)).until(() -> count("claim_inbox", background) == 4);
        assertThat(processor.process(background, 24)).isEqualTo(4);
    }

    private void assertLedger(long campaign, int rows, int issued) {
        assertThat(count("claim_inbox", campaign)).isEqualTo(rows);
        assertThat(
                        jdbc.queryForObject(
                                "SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=? AND status='DONE'",
                                Long.class,
                                campaign))
                .isEqualTo(issued);
        assertThat(
                        jdbc.queryForObject(
                                "SELECT COUNT(*) FROM claim_inbox_slots WHERE campaign_id=? AND occupied=TRUE",
                                Long.class,
                                campaign))
                .isEqualTo(rows - issued);
        for (String table : new String[] {"claim_results", "fulfillment_orders", "user_vouchers"})
            assertThat(count(table, campaign)).as(table).isEqualTo(issued);
    }

    private long count(String table, long campaign) {
        return jdbc.queryForObject(
                "SELECT COUNT(*) FROM " + table + " WHERE campaign_id=?", Long.class, campaign);
    }

    private long publish(SessionApi admin) throws Exception {
        var now = Instant.now();
        var draft =
                new DraftRequest(
                        "受理超时重试",
                        "",
                        4,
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
                        ClaimCommand.UNIT_POOL,
                        ClaimDispatch.SQL_INBOX);
        String id = admin.call("POST", "/api/admin/campaigns", draft, 201).path("id").asString();
        admin.call("POST", "/api/admin/campaigns/" + id + "/publish", null, 200);
        return Long.parseLong(id);
    }
}
