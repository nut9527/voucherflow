package com.example.voucherflow.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;

import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import com.example.voucherflow.fulfillment.FulfillmentProperties;
import com.example.voucherflow.fulfillment.supplier.SupplierProtocol;
import com.example.voucherflow.queue.ClaimCommand;
import com.example.voucherflow.queue.ClaimDecisions;
import com.example.voucherflow.queue.ClaimQueueBudget;
import com.example.voucherflow.queue.ClaimQueueMetrics;
import com.example.voucherflow.queue.ClaimQueueProperties;
import com.example.voucherflow.support.IsolatedRocketMq;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.example.voucherflow.support.SessionApi;
import com.sun.net.httpserver.HttpServer;

import io.micrometer.core.instrument.MeterRegistry;
import tools.jackson.databind.ObjectMapper;

@Testcontainers
class QueuedClaimBrokerCheck extends MySqlIntegrationTest {
        @Container
        static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);

        static final IsolatedRocketMq MQ = new IsolatedRocketMq();
        static final String PASSWORD = "test-only-User-123";
        static final String SECRET = "broker-check-ticket-secret-at-least-32-bytes";

        @DynamicPropertySource
        static void properties(DynamicPropertyRegistry p) {
                MQ.startWithTopics(RocketMqRuntime.TOPIC, RocketMqRuntime.UNIT_POOL_TOPIC);
                p.add("spring.data.redis.host", REDIS::getHost);
                p.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
                p.add("voucherflow.session-store", () -> "redis");
                p.add("voucherflow.messaging.endpoints", MQ::endpoint);
                p.add("voucherflow.messaging.enabled", () -> true);
                p.add("voucherflow.messaging.status-cache-enabled", () -> true);
                p.add("voucherflow.inventory.single-ledger", () -> true);
                p.add("voucherflow.inventory.unit-pool-publication-enabled", () -> true);
                p.add("voucherflow.messaging.unit-pool-producer-enabled", () -> true);
                p.add("voucherflow.messaging.counter-route-enabled", () -> true);
                p.add("voucherflow.messaging.unit-pool-route-enabled", () -> true);
                p.add("voucherflow.messaging.consumer-enabled", () -> false);
                p.add("voucherflow.messaging.ticket-secret", () -> SECRET);
                p.add("voucherflow.messaging.request-timeout", () -> "2s");
                p.add("voucherflow.messaging.service-rate", () -> 2);
                p.add("voucherflow.messaging.queue-budget", () -> "1s");
                p.add("voucherflow.fulfillment.enabled", () -> true);
                p.add("voucherflow.fulfillment.worker-enabled", () -> false);
                p.add("voucherflow.fulfillment.api-token", () -> SECRET);
                p.add("voucherflow.fulfillment.callback-secret", () -> SECRET);
                p.add("voucherflow.fulfillment.max-reserved-per-campaign", () -> 1);
        }

        @AfterAll
        static void closeBroker(@Autowired RocketMqRuntime runtime) throws Exception {
                runtime.close();
                MQ.close();
        }

        @Autowired
        RocketMqRuntime sender;
        @Autowired
        ClaimDecisions decisions;
        @Autowired
        ClaimQueueBudget budget;
        @Autowired
        ClaimQueueMetrics queueMetrics;
        @Autowired
        MeterRegistry metrics;
        @Autowired
        FulfillmentProperties supplier;
        @Autowired
        ObjectMapper json;
        @Autowired
        StringRedisTemplate redis;

        @Test
        @Timeout(120)
        void dedicatedBrokerWorkerFulfillsPublishedUnitCampaign() throws Exception {
                String base = "http://127.0.0.1:" + port;
                var admin = new SessionApi(base, "admin-demo", "test-only-Admin-123");
                var user = new SessionApi(base, "user-demo", PASSWORD);
                long store = testStoreId();
                String clerkName = "clerk-" + UUID.randomUUID();
                admin.call("POST", "/api/admin/stores/" + store + "/clerks",
                                Map.of("username", clerkName, "password", PASSWORD), 201);
                var clerk = new SessionApi(base, clerkName, PASSWORD);
                long campaign = campaign(admin, store, "QUEUED", false, ClaimCommand.UNIT_POOL);
                var detail = admin.call("GET", "/api/admin/campaigns/" + campaign, null, 200);
                assertThat(detail.path("claimDispatch").asString()).isEqualTo("BROKER");
                assertThat(detail.path("claimEngineVersion").asInt()).isEqualTo(ClaimCommand.UNIT_POOL);
                assertThat(detail.path("claimRouteIssue").isNull()).isTrue();

                // 专用消费者可晚于发布和受理启动，不能靠当前进程的 consumer-enabled 判定通道。
                await(sender::ready);
                var receipt = user.call("POST", "/api/campaigns/" + campaign + "/claim", null, 202);
                String claim = receipt.path("claimId").asString();
                assertThat(count("SELECT COUNT(*) FROM broker_claim_admissions WHERE campaign_id=? "
                                + "AND engine_version=2 AND confirmed_at IS NOT NULL", campaign)).isOne();
                try (var worker = new RocketMqRuntime(workerConfig(), decisions, budget, json,
                                1, false, 1, false, false, RocketMqRuntime.WorkerEngine.UNIT_POOL)) {
                        worker.start();
                        await(() -> count("SELECT COUNT(*) FROM claim_results WHERE campaign_id=?", campaign) == 1
                                        && redis.opsForZSet().score("vf:{claim-queue}:accepted", claim) == null);
                        var found = user.call("GET", "/api/me/claims/by-campaign/" + campaign + "?includeVoucher=true",
                                        null, 200);
                        assertThat(found.path("claimId").asString()).isEqualTo(claim);
                        assertThat(found.path("status").asString()).isEqualTo("FULFILLED");
                        var redeemed = clerk.call("POST", "/api/clerk/redemptions",
                                        Map.of("code", found.path("voucher").path("redemptionCode").asString()), 200);
                        assertThat(redeemed.path("voucherId").asString()).isEqualTo(found.path("voucherId").asString());
                        var stats = admin.call("GET", "/api/admin/campaigns/" + campaign + "/stats/diagnostics", null, 200);
                        assertThat(stats.path("consistent").asBoolean()).isTrue();
                        assertThat(stats.path("stats").path("usedCount").asInt()).isOne();
                }
        }

        private ClaimQueueProperties workerConfig() {
                return new ClaimQueueProperties(true, true, MQ.endpoint(), false, "", "", SECRET,
                                1, 80, 80, Duration.ofSeconds(40), Duration.ofSeconds(3));
        }

        @Test
        @Timeout(240)
        void redeliveryAfterConsumerRestartAndDirectServiceDuringBrokerOutage() throws Exception {
                String base = "http://127.0.0.1:" + port;
                var admin = new SessionApi(base, "admin-demo", "test-only-Admin-123");
                var user = new SessionApi(base, "user-demo", PASSWORD);
                String extra = "queue-guest-" + UUID.randomUUID();
                jdbc.update(
                                "INSERT INTO users(username,password_hash,role) SELECT ?,password_hash,'USER' FROM users WHERE username='user-demo'",
                                extra);
                var guest = new SessionApi(base, extra, PASSWORD);
                long store = testStoreId();
                String clerkName = "clerk-" + UUID.randomUUID();
                admin.call(
                                "POST",
                                "/api/admin/stores/" + store + "/clerks",
                                Map.of("username", clerkName, "password", PASSWORD),
                                201);
                var clerk = new SessionApi(base, clerkName, PASSWORD);
                long hot = campaign(admin, store, "QUEUED");
                long direct = campaign(admin, store, "DIRECT");
                await(sender::ready);

                String statusPath;
                String claimId;
                var initialReceipt = user.call("POST", "/api/campaigns/" + hot + "/claim", null, 202);
                claimId = initialReceipt.path("claimId").asString();
                statusPath = "/api/me/claims/" + claimId;
                try (var first = consumer()) {
                        var ticket = Map.of("X-Claim-Ticket", initialReceipt.path("ticket").asString());
                        assertThat(user.call("GET", statusPath, null, 200, ticket).path("status").asString())
                                        .isEqualTo("QUEUED");
                        await(() -> {
                                queueMetrics.refresh();
                                return metrics.get("vf.claim.queue.oldest.pending.seconds").gauge().value() >= 1;
                        });
                        guest.call("POST", "/api/campaigns/" + hot + "/claim", null, 429);
                        assertThat(metrics.get("vf.claim.queue.throttled.reason").tag("reason", "campaign-age")
                                        .counter().count()).isPositive();
                        assertThat(metrics.get("vf.claim.queue.pending").gauge().value()).isEqualTo(1);
                        assertThat(metrics.get("vf.claim.queue.oldest.pending.seconds").gauge().value())
                                        .isPositive();
                        long everyday = campaign(admin, store, "DIRECT");
                        var issued = guest.call("POST", "/api/campaigns/" + everyday + "/claim", null, 201);
                        var card = guest.call(
                                        "GET",
                                        "/api/me/vouchers/" + issued.path("voucherId").asString(),
                                        null,
                                        200);
                        clerk.call(
                                        "POST",
                                        "/api/clerk/redemptions",
                                        Map.of("code", card.path("redemptionCode").asString()),
                                        200);
                        assertThat(user.call("GET", statusPath, null, 200, ticket).path("status").asString())
                                        .isEqualTo("QUEUED");
                        assertThat(user.call("GET", statusPath, null, 200).path("status").asString())
                                        .isEqualTo("QUEUED");
                        assertThat(admin.call("GET", "/api/admin/claims/" + claimId, null, 200)
                                        .path("status").asString()).isEqualTo("QUEUED");
                        user.call("GET", "/api/admin/claims/" + claimId, null, 403);
                        clerk.call("GET", "/api/admin/claims/" + claimId, null, 403);
                        guest.call("GET", statusPath, null, 404, ticket);
                        assertThat(
                                        user.call("POST", "/api/campaigns/" + hot + "/claim", null, 202)
                                                        .path("claimId")
                                                        .asString())
                                        .isEqualTo(claimId);

                        // 持有 A 的消息但延迟办理；让 B 走真实生产消费事务和 ACK，并在 A 待决期间核销。
                        var held = receive(first, Duration.ofSeconds(75));
                        var buffer = held.getBody();
                        var body = new byte[buffer.remaining()];
                        buffer.get(body);
                        var command = json.readValue(body, ClaimCommand.class);
                        assertThat(command.claimId().toString()).isEqualTo(claimId);
                        long secondCampaign = campaign(admin, store, "QUEUED");
                        var second = guest.call("POST", "/api/campaigns/" + secondCampaign + "/claim", null, 202);
                        var secondId = second.path("claimId").asString();
                        sender.process(first, receive(first, Duration.ofSeconds(30)));
                        var secondResult = guest.call("GET", "/api/me/claims/" + secondId, null, 200);
                        assertThat(secondResult.path("status").asString()).isEqualTo("FULFILLED");
                        String secondVoucher = "/api/me/vouchers/" + secondResult.path("voucherId").asString();
                        var secondCard = guest.call("GET", secondVoucher, null, 200);
                        clerk.call("POST", "/api/clerk/redemptions",
                                        Map.of("code", secondCard.path("redemptionCode").asString()), 200);
                        assertThat(guest.call("GET", secondVoucher, null, 200).path("status").asString()).isEqualTo("USED");
                        assertThat(redis.opsForZSet().score("vf:{claim-queue}:accepted", secondId)).isNull();
                        assertThat(user.call("GET", statusPath, null, 200, ticket).path("status").asString())
                                        .isEqualTo("QUEUED");
                        first.changeInvisibleDuration(held, Duration.ofSeconds(10));
                        decisions.process(command);
                        redis.delete("vf:claim:status:v1:" + command.userId() + ":" + claimId);
                        assertThat(user.call("GET", statusPath, null, 200).path("status").asString())
                                        .isEqualTo("FULFILLED");
                        // 在业务事务已提交、Redis 积压尚未清理、消息尚未确认时关闭消费者。
                }

                assertThat(redis.opsForZSet().score("vf:{claim-queue}:accepted", claimId)).isNotNull();
                var workerConfig = workerConfig();
                try (var replacement = new RocketMqRuntime(workerConfig, decisions, budget, json, 1)) {
                        replacement.start();
                        // 接替的消费者处理原消息的重投后，才会释放这笔积压名额。
                        await(() -> redis.opsForZSet().score("vf:{claim-queue}:accepted", claimId) == null);
                        assertThat(count("SELECT COUNT(*) FROM fulfillment_orders WHERE campaign_id=?", hot))
                                        .isEqualTo(1);
                        assertThat(count("SELECT COUNT(*) FROM user_vouchers WHERE campaign_id=?", hot))
                                        .isEqualTo(1);
                        assertThat(count("SELECT COUNT(*) FROM stock_ledger WHERE campaign_id=? AND entry_type='LOCAL_ISSUE'", hot))
                                        .isOne();
                        assertThat(count("SELECT COUNT(*) FROM stock_ledger WHERE campaign_id=?", hot)).isOne();
                        guest.call("GET", statusPath, null, 404);
                        var trace = admin.call("GET", "/api/admin/claims/" + claimId, null, 200);
                        assertThat(trace.path("campaignId").asLong()).isEqualTo(hot);
                        assertThat(trace.path("redemption").isNull()).isTrue();
                        var hotVoucher = user.call(
                                        "GET",
                                        "/api/me/vouchers/" + trace.path("voucherId").asString(),
                                        null,
                                        200);
                        var hotReceipt = clerk.call(
                                        "POST",
                                        "/api/clerk/redemptions",
                                        Map.of("code", hotVoucher.path("redemptionCode").asString()),
                                        200);
                        var after = admin.call("GET", "/api/admin/claims/" + claimId, null, 200);
                        assertThat(after.path("redemption").path("id").asString())
                                        .isEqualTo(hotReceipt.path("id").asString());

                        MQ.pauseBroker();
                        try {
                                guest.call("POST", "/api/campaigns/" + hot + "/claim", null, 503);
                                var local = user.call("POST", "/api/campaigns/" + direct + "/claim", null, 201);
                                String path = "/api/me/vouchers/" + local.path("voucherId").asString();
                                var voucher = user.call("GET", path, null, 200);
                                String code = voucher.path("redemptionCode").asString();
                                var redeemed = clerk.call("POST", "/api/clerk/redemptions", Map.of("code", code), 200);
                                var replay = clerk.call("POST", "/api/clerk/redemptions", Map.of("code", code), 200);
                                assertThat(replay.path("id").asString()).isEqualTo(redeemed.path("id").asString());
                                assertThat(user.call("GET", path, null, 200).path("status").asString())
                                                .isEqualTo("USED");
                        } finally {
                                MQ.resumeBroker();
                        }
                        var receipt = guest.call("POST", "/api/campaigns/" + hot + "/claim", null, 202);
                        UUID rejected = UUID.fromString(receipt.path("claimId").asString());
                        long guestId = jdbc.queryForObject("SELECT id FROM users WHERE username=?", Long.class, extra);
                        await(() -> decisions.find(rejected, guestId)
                                        .filter(row -> "REJECTED".equals(row.status())).isPresent());
                        var result = guest.call("GET", "/api/me/claims/" + rejected, null, 200);
                        assertThat(result.path("reason").asString()).isEqualTo("OUT_OF_STOCK");
                        var refused = admin.call("GET", "/api/admin/claims/" + rejected, null, 200);
                        assertThat(refused.path("status").asString()).isEqualTo("REJECTED");
                        assertThat(refused.path("reason").asString()).isEqualTo("OUT_OF_STOCK");
                        assertThat(refused.path("orderId").isNull()).isTrue();
                        await(
                                        () -> redis.opsForZSet()
                                                        .score("vf:{claim-queue}:accepted",
                                                                        rejected.toString()) == null);
                        queuedSupplierAndCapacityDeadline(admin, user, guest, store, guestId);
                }
                long withdrawn = campaign(admin, store, "QUEUED");
                long owner = jdbc.queryForObject("SELECT id FROM users WHERE username='user-demo'", Long.class);
                var lostReceipt = new ClaimCommand(withdrawn, owner, Instant.now());
                // Broker 已收到原消息，但 API 丢失了发送回执，尚未在 Redis 中登记入队确认。
                assertThat(budget.reserve(withdrawn, lostReceipt.claimId())).isPresent();
                sender.send(lostReceipt);
                var retry = user.call("POST", "/api/campaigns/" + withdrawn + "/claim", null, 202);
                assertThat(retry.path("claimId").asString()).isEqualTo(lostReceipt.claimId().toString());
                Thread.sleep(5000);
                assertThat(decisions.find(lostReceipt.claimId(), owner).orElseThrow().status()).isEqualTo("QUEUED");
                admin.call("POST", "/api/admin/campaigns/" + withdrawn + "/disable", null, 200);
                try (var restarted = new RocketMqRuntime(workerConfig, decisions, budget, json, 1)) {
                        restarted.start();
                        await(() -> decisions.find(lostReceipt.claimId(), owner)
                                        .filter(row -> "REJECTED".equals(row.status())).isPresent());
                        var terminal = user.call("GET", "/api/me/claims/by-campaign/" + withdrawn, null, 200);
                        assertThat(terminal.path("reason").asString()).isEqualTo("CAMPAIGN_DISABLED");
                        assertThat(
                                        count(
                                                        "SELECT COUNT(*) FROM fulfillment_orders WHERE campaign_id=?",
                                                        withdrawn))
                                        .isZero();
                        assertThat(count("SELECT COUNT(*) FROM claim_results WHERE campaign_id=?", withdrawn))
                                        .isOne();
                }
        }

        private void queuedSupplierAndCapacityDeadline(
                        SessionApi admin, SessionApi user, SessionApi guest, long store, long guestId)
                        throws Exception {
                long campaign = campaign(admin, store, "QUEUED", true);
                long userId = jdbc.queryForObject("SELECT id FROM users WHERE username='user-demo'", Long.class);
                assertThat(decisions.tryProcessLocalBatch(List.of(
                                new ClaimCommand(campaign, userId, Instant.now()),
                                new ClaimCommand(campaign, guestId, Instant.now())))).isFalse();
                var first = user.call("POST", "/api/campaigns/" + campaign + "/claim", null, 202);
                String firstId = first.path("claimId").asString();
                await(
                                () -> decisions.find(UUID.fromString(firstId), userId).isPresent()
                                                && redis.opsForZSet().score("vf:{claim-queue}:accepted",
                                                                firstId) == null);
                assertThat(
                                user.call("GET", "/api/me/claims/" + firstId, null, 200)
                                                .path("status")
                                                .asString())
                                .isEqualTo("PROCESSING");

                var second = guest.call("POST", "/api/campaigns/" + campaign + "/claim", null, 202);
                UUID secondId = UUID.fromString(second.path("claimId").asString());
                await(() -> decisions.find(secondId, guestId)
                                .filter(row -> "REJECTED".equals(row.status())).isPresent());
                assertThat(
                                guest.call("GET", "/api/me/claims/" + secondId, null, 200)
                                                .path("reason")
                                                .asString())
                                .isEqualTo("SUPPLIER_CAPACITY");
                assertThat(count("SELECT COUNT(*) FROM fulfillment_orders WHERE campaign_id=?", campaign))
                                .isEqualTo(1);

                var endpoint = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
                endpoint.createContext(
                                "/supplier/fulfillments",
                                exchange -> {
                                        try (exchange) {
                                                var req = json.readValue(
                                                                exchange.getRequestBody(),
                                                                SupplierProtocol.IssueRequest.class);
                                                var result = new SupplierProtocol.Result(
                                                                req.requestNo(),
                                                                req.productCode(),
                                                                req.subjectRef(),
                                                                "SUCCEEDED",
                                                                1L,
                                                                "supplier-" + req.requestNo());
                                                byte[] response = json.writeValueAsBytes(result);
                                                exchange.sendResponseHeaders(200, response.length);
                                                exchange.getResponseBody().write(response);
                                        }
                                });
                endpoint.start();
                try {
                        supplier.setBaseUrl("http://127.0.0.1:" + endpoint.getAddress().getPort());
                        supplier.setWorkerEnabled(true);
                        await(
                                        () -> decisions
                                                        .find(UUID.fromString(firstId), userId)
                                                        .orElseThrow()
                                                        .voucherId() != null);
                        var issued = admin.call("GET", "/api/admin/claims/" + firstId, null, 200);
                        assertThat(issued.path("status").asString()).isEqualTo("FULFILLED");
                        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(10)).until(() ->
                                user.call("GET", "/api/me/claims/" + firstId, null, 200)
                                .path("status").asString().equals("FULFILLED"));
                        assertThat(
                                        count(
                                                        "SELECT COUNT(*) FROM user_vouchers WHERE campaign_id=? AND supplier_voucher_ref IS NOT NULL",
                                                        campaign))
                                        .isEqualTo(1);
                } finally {
                        supplier.setWorkerEnabled(false);
                        endpoint.stop(0);
                }
        }

        private SimpleConsumer consumer() throws Exception {
                return ClientServiceProvider.loadService()
                                .newSimpleConsumerBuilder()
                                .setClientConfiguration(
                                                ClientConfiguration.newBuilder()
                                                                .setEndpoints(MQ.endpoint())
                                                                .enableSsl(false)
                                                                .build())
                                .setConsumerGroup(RocketMqRuntime.GROUP)
                                .setAwaitDuration(Duration.ofSeconds(5))
                                .setSubscriptionExpressions(Map.of(RocketMqRuntime.TOPIC, FilterExpression.SUB_ALL))
                                .build();
        }

        private MessageView receive(SimpleConsumer consumer, Duration invisibility) throws Exception {
                var deadline = Instant.now().plusSeconds(40);
                while (Instant.now().isBefore(deadline)) {
                        var messages = consumer.receive(1, invisibility);
                        if (!messages.isEmpty()) {
                                return messages.getFirst();
                        }
                }
                throw new AssertionError("Accepted claim was not delivered");
        }

        private long campaign(SessionApi admin, long store, String mode) throws Exception {
                return campaign(admin, store, mode, false);
        }

        private long campaign(SessionApi admin, long store, String mode, boolean partner)
                        throws Exception {
                return campaign(admin, store, mode, partner, null);
        }

        private long campaign(SessionApi admin, long store, String mode, boolean partner, Integer engine)
                        throws Exception {
                var now = Instant.now();
                Map<String, Object> draft = new HashMap<>(
                                Map.of(
                                                "storeId",
                                                store,
                                                "name",
                                                "Broker check " + mode,
                                                "totalStock",
                                                partner ? 2 : 1,
                                                "claimMode",
                                                mode,
                                                "fulfillmentMode",
                                                partner ? "SUPPLIER" : "LOCAL",
                                                "redeemableItem",
                                                "Coffee",
                                                "usageRules",
                                                "In store",
                                                "startAt",
                                                now.minusSeconds(60).toString(),
                                                "endAt",
                                                now.plusSeconds(1800).toString(),
                                                "redeemEndAt",
                                                now.plusSeconds(3600).toString()));
                if (engine != null) draft.put("claimEngineVersion", engine);
                if (partner) {
                        draft.put("supplierId", "simulator");
                        draft.put("productCode", "coffee");
                        draft.put("contractVersion", "v1");
                }
                long id = admin.call("POST", "/api/admin/campaigns", draft, 201).path("id").asLong();
                admin.call("POST", "/api/admin/campaigns/" + id + "/publish", null, 200);
                return id;
        }

        private long count(String sql, long campaign) {
                return jdbc.queryForObject(sql, Long.class, campaign);
        }

        private static void await(BooleanSupplier condition) throws InterruptedException {
                long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
                while (!condition.getAsBoolean()) {
                        if (System.nanoTime() >= deadline)
                                throw new AssertionError("Timed out waiting for broker recovery");
                        Thread.sleep(100);
                }
        }
}
