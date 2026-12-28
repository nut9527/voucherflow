package com.example.voucherflow.infrastructure;

import static com.example.voucherflow.infrastructure.RocketMqRuntime.GROUP;
import static com.example.voucherflow.infrastructure.RocketMqRuntime.TOPIC;
import static org.assertj.core.api.Assertions.assertThat;

import apache.rocketmq.v2.Code;
import apache.rocketmq.v2.ForwardMessageToDeadLetterQueueRequest;
import apache.rocketmq.v2.Resource;
import com.example.voucherflow.queue.ClaimCommand;
import com.example.voucherflow.queue.ClaimDecisions;
import com.example.voucherflow.queue.ClaimQueueBudget;
import com.example.voucherflow.queue.ClaimQueueProperties;
import com.example.voucherflow.support.IsolatedRocketMq;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.example.voucherflow.support.SessionApi;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.apache.rocketmq.client.java.impl.ClientImpl;
import org.apache.rocketmq.client.java.message.MessageViewImpl;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.ObjectMapper;

/** 独立的顾客清单、真实投递和 MySQL 决定，均不借助 Redis 构造预期结果。 */
@Testcontainers
class BrokerRecoveryCheck extends MySqlIntegrationTest {
    @Container
    static final GenericContainer<?> REDIS =
            new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);

    static final IsolatedRocketMq MQ = new IsolatedRocketMq();
    private static final String QUEUE = "vf:{claim-queue}:";
    private static final String PASSWORD = "test-only-User-123";

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry p) {
        MQ.start();
        p.add("spring.data.redis.host", REDIS::getHost);
        p.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        p.add("voucherflow.messaging.endpoints", MQ::endpoint);
        p.add("voucherflow.messaging.enabled", () -> true);
        p.add("voucherflow.messaging.counter-route-enabled", () -> true);
        p.add("voucherflow.messaging.consumer-enabled", () -> false);
        p.add(
                "voucherflow.messaging.ticket-secret",
                () -> "isolated-broker-recovery-test-only-32-bytes");
        p.add("voucherflow.inventory.single-ledger", () -> true);
    }

    @AfterAll
    static void closeBroker(@Autowired RocketMqRuntime sender) throws Exception {
        try {
            sender.close();
        } finally {
            MQ.close();
        }
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class Faults {
        @Bean
        @Primary
        RegistrationFailure registrationFailure(
                StringRedisTemplate redis, ClaimQueueProperties config, MeterRegistry metrics) {
            return new RegistrationFailure(redis, config, metrics);
        }
    }

    // 只在首个发送确认和登记之间要求至少一个副本。独立的单节点 Redis 会真实拒绝 Lua 写入。
    static class RegistrationFailure extends ClaimQueueBudget {
        private final AtomicBoolean armed = new AtomicBoolean(true);
        private final StringRedisTemplate redis;
        volatile UUID unregistered;
        volatile long started;
        volatile long outageNanos;

        RegistrationFailure(
                StringRedisTemplate redis, ClaimQueueProperties config, MeterRegistry metrics) {
            super(redis, config, metrics);
            this.redis = redis;
        }

        @Override
        public long confirmed(long campaign, UUID id, String token, boolean rank) {
            if (!armed.compareAndSet(true, false))
                return super.confirmed(campaign, id, token, rank);
            started = System.nanoTime();
            requireReplicas("1");
            try {
                return super.confirmed(campaign, id, token, rank);
            } catch (DataAccessException failure) {
                if (failure.getMostSpecificCause().toString().contains("NOREPLICAS"))
                    unregistered = id;
                throw failure;
            } finally {
                requireReplicas("0");
                outageNanos = System.nanoTime() - started;
            }
        }

        private void requireReplicas(String count) {
            redis.execute(
                    (RedisCallback<Void>)
                            connection -> {
                                connection
                                        .serverCommands()
                                        .setConfig("min-replicas-to-write", count);
                                return null;
                            });
        }
    }

    @Autowired RegistrationFailure fault;
    @Autowired RocketMqRuntime runtime;
    @Autowired ClaimDecisions decisions;
    @Autowired ObjectMapper json;
    @Autowired StringRedisTemplate redis;

    private record ClientRecord(
            String customer,
            long campaign,
            boolean sent,
            String response,
            String claimId,
            Instant completedAt) {}

    @Test
    @Timeout(175)
    void reconcileUnregisteredReceiptRedeliveryAndDeadLetterReplay() throws Exception {
        String base = "http://127.0.0.1:" + port;
        var admin = new SessionApi(base, "admin-demo", "test-only-Admin-123");
        var first = new SessionApi(base, "user-demo", PASSWORD);
        var second = customer(base);
        var lost = customer(base);
        long campaign = publish(admin);
        String submit = "/api/campaigns/" + campaign + "/claim";
        String byCampaign = "/api/me/claims/by-campaign/" + campaign;
        String localQueue = QUEUE + "campaign:" + campaign + ":";
        long deadline = System.nanoTime() + Duration.ofSeconds(35).toNanos();
        while (!runtime.ready() && System.nanoTime() < deadline) Thread.sleep(100);
        assertThat(runtime.ready()).isTrue();

        try (var consumer = consumer()) {
            var a =
                    new ClientRecord(
                            "A", campaign, true, "202", claim(first, submit), Instant.now());
            assertThat(fault.unregistered).isEqualTo(UUID.fromString(a.claimId()));
            long start = fault.started;
            var b =
                    new ClientRecord(
                            "B", campaign, true, "202", claim(second, submit), Instant.now());
            long newClaimMs = elapsed(start);
            // 服务端已受理，客户端主动丢弃响应体，后续只能按活动找回。
            var discarded =
                    lost.exchange("POST", submit, null, Map.of(), BodyHandlers.discarding());
            assertThat(discarded.statusCode()).isEqualTo(202);
            var c = new ClientRecord("C", campaign, true, "BODY_DISCARDED", null, Instant.now());
            var directory = Files.createDirectories(Path.of("target", "broker-recovery"));
            Files.writeString(
                    directory.resolve("clients.json"), json.writeValueAsString(List.of(a, b, c)));

            Set<String> confirmed = Set.of(a.claimId(), b.claimId());
            // 不参考 Redis 或客户端回执构建 SQL 清单。成功受理不代表已经出券。
            var manifest = unresolved(campaign);
            assertThat(manifest).hasSize(3).containsAll(confirmed);
            assertThat(decided(campaign)).isEmpty();
            for (String id : confirmed) {
                var trace =
                        admin.call(
                                "GET",
                                "/api/admin/claims/" + id + "?includeUnconfirmed=true",
                                null,
                                200);
                assertThat(trace.path("status").asString()).isEqualTo("QUEUED");
                assertThat(trace.path("orderId").isNull()).isTrue();
            }
            var found = lost.call("GET", byCampaign, null, 200);
            assertThat(found.path("status").asString()).isEqualTo("QUEUED");
            assertThat(first.call("GET", byCampaign, null, 200).path("claimId").asString())
                    .isEqualTo(a.claimId());
            second.call("GET", "/api/me/claims/" + a.claimId(), null, 404);
            var accepted = redis.opsForZSet().range(QUEUE + "accepted", 0, -1);
            assertThat(accepted).contains(b.claimId()).doesNotContain(a.claimId()).hasSize(2);
            assertThat(redis.opsForZSet().range(localQueue + "accepted", 0, -1))
                    .containsExactlyInAnyOrderElementsOf(accepted);

            Map<String, MessageView> deliveries = new LinkedHashMap<>();
            for (int i = 0; i < 3; i++) {
                var message = receive(consumer);
                String id = command(message).claimId().toString();
                assertThat(deliveries.put(id, message)).isNull();
            }
            assertThat(manifest).containsExactlyInAnyOrderElementsOf(deliveries.keySet());
            var missingIndex = manifest.stream().filter(id -> !accepted.contains(id)).toList();
            var missingMessage =
                    manifest.stream().filter(id -> !deliveries.containsKey(id)).toList();
            assertThat(missingIndex).containsExactly(a.claimId());
            assertThat(missingMessage).isEmpty();
            String orphan =
                    deliveries.keySet().stream()
                            .filter(id -> !confirmed.contains(id))
                            .findFirst()
                            .orElseThrow();
            assertThat(accepted).contains(orphan);
            assertThat(found.path("claimId").asString()).isEqualTo(orphan);
            // 首次确认写 Redis 失败。同号重试从已落库的受理事实找回，不再向 Broker 发消息。
            assertThat(claim(first, submit)).isEqualTo(a.claimId());
            assertThat(unresolved(campaign)).containsExactlyInAnyOrderElementsOf(manifest);
            runtime.process(consumer, deliveries.get(orphan));

            // A 在业务提交后中断，未清理积压、未 ACK。B 则在产生决定前转入真实死信队列。
            var committed = deliveries.get(a.claimId());
            decisions.process(command(committed));
            assertThat(unresolved(campaign)).containsExactly(b.claimId());
            consumer.changeInvisibleDuration(committed, Duration.ofSeconds(5));
            var failed = deliveries.get(b.claimId());
            sendToDeadLetter(consumer, failed);
            var retry = receive(consumer);
            assertThat(command(retry)).isEqualTo(command(committed));
            assertThat(retry.getDeliveryAttempt()).isGreaterThan(1);
            runtime.process(consumer, retry);
            assertThat(redis.opsForZSet().range(QUEUE + "accepted", 0, -1))
                    .containsExactly(b.claimId());
            assertThat(decided(campaign)).containsExactlyInAnyOrder(a.claimId(), orphan);
            replayArchived(body(failed));
            var replay = receive(consumer);
            assertThat(body(replay)).isEqualTo(body(failed));
            runtime.process(consumer, replay);

            verifyFound(first, byCampaign, a.claimId());
            verifyFound(second, byCampaign, b.claimId());
            verifyFound(lost, byCampaign, orphan);
            for (String id : deliveries.keySet()) {
                var trace =
                        admin.call(
                                "GET",
                                "/api/admin/claims/" + id + "?includeUnconfirmed=true",
                                null,
                                200);
                assertThat(trace.path("status").asString()).isEqualTo("FULFILLED");
                assertThat(trace.path("orderId").asString()).isNotBlank();
            }
            long receiptsMs = elapsed(start);
            var results = decided(campaign);
            assertThat(results).containsExactlyInAnyOrderElementsOf(deliveries.keySet());
            assertThat(unresolved(campaign)).isEmpty();
            assertThat(
                            jdbc.queryForList(
                                    """
                    SELECT claim_id FROM broker_claim_admissions
                    WHERE campaign_id=? AND engine_version=1 AND confirmed_at IS NOT NULL
                    """,
                                    String.class,
                                    campaign))
                    .containsExactlyInAnyOrderElementsOf(results);
            verifyAccounting(admin, campaign);
            for (String prefix : List.of(QUEUE, localQueue)) {
                assertThat(redis.opsForZSet().size(prefix + "accepted")).isZero();
                assertThat(redis.opsForZSet().size(prefix + "sending")).isZero();
            }
            var summary =
                    new LinkedHashMap<String, Object>(
                            Map.of(
                                    "missingIndex",
                                    missingIndex,
                                    "missingMessage",
                                    missingMessage,
                                    "recoveredWithoutResponse",
                                    orphan,
                                    "decisions",
                                    results,
                                    "deliveryAttempt",
                                    retry.getDeliveryAttempt(),
                                    "deadLettersReplayed",
                                    1,
                                    "redisWriteOutageMicros",
                                    TimeUnit.NANOSECONDS.toMicros(fault.outageNanos),
                                    "newClaimMs",
                                    newClaimMs,
                                    "allReceiptsMs",
                                    receiptsMs,
                                    "accountingMs",
                                    elapsed(start)));
            summary.put("confirmedBeforeConsumption", manifest);
            summary.put("redisIndexedBeforeRetry", accepted.size());
            summary.put("unresolvedAfterRecovery", unresolved(campaign).size());
            summary.put("queuedFoundByCampaignBeforeDecision", true);
            Files.writeString(directory.resolve("result.json"), json.writeValueAsString(summary));
        }
    }

    private static long elapsed(long start) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    }

    private SessionApi customer(String base) throws Exception {
        String login = "customer-" + UUID.randomUUID();
        jdbc.update(
                """
                INSERT INTO users(username,password_hash,role)
                SELECT ?,password_hash,'USER' FROM users WHERE username='user-demo'
                """,
                login);
        return new SessionApi(base, login, PASSWORD);
    }

    private long publish(SessionApi admin) throws Exception {
        Instant now = Instant.now();
        long campaign =
                admin.call(
                                "POST",
                                "/api/admin/campaigns",
                                Map.of(
                                        "storeId",
                                        testStoreId(),
                                        "name",
                                        "Broker recovery",
                                        "totalStock",
                                        3,
                                        "claimMode",
                                        "QUEUED",
                                        "fulfillmentMode",
                                        "LOCAL",
                                        "redeemableItem",
                                        "Coffee",
                                        "usageRules",
                                        "In store",
                                        "startAt",
                                        now.minusSeconds(60).toString(),
                                        "endAt",
                                        now.plusSeconds(1800).toString(),
                                        "redeemEndAt",
                                        now.plusSeconds(3600).toString()),
                                201)
                        .path("id")
                        .asLong();
        var active = admin.call("POST", "/api/admin/campaigns/" + campaign + "/publish", null, 200);
        assertThat(active.path("claimDispatch").asString()).isEqualTo("BROKER");
        return campaign;
    }

    private String claim(SessionApi user, String path) throws Exception {
        return user.call("POST", path, null, 202).path("claimId").asString();
    }

    private void verifyFound(SessionApi customer, String path, String id) throws Exception {
        var receipt = customer.call("GET", path, null, 200);
        assertThat(receipt.path("claimId").asString()).isEqualTo(id);
        assertThat(receipt.path("status").asString()).isEqualTo("FULFILLED");
    }

    private List<String> decided(long campaign) {
        return jdbc.queryForList(
                "SELECT claim_id FROM claim_results WHERE campaign_id=?", String.class, campaign);
    }

    private List<String> unresolved(long campaign) {
        return jdbc.queryForList(
                """
                SELECT a.claim_id FROM broker_claim_admissions a
                LEFT JOIN claim_results r ON r.claim_id=a.claim_id AND r.campaign_id=a.campaign_id AND r.user_id=a.user_id
                LEFT JOIN fulfillment_orders o ON o.id=r.order_id AND o.user_id=a.user_id AND o.campaign_id=a.campaign_id
                WHERE a.campaign_id=? AND a.confirmed_at IS NOT NULL AND o.id IS NULL AND r.rejection IS NULL
                """,
                String.class,
                campaign);
    }

    private void verifyAccounting(SessionApi admin, long campaign) throws Exception {
        var stats =
                admin.call(
                        "GET",
                        "/api/admin/campaigns/" + campaign + "/stats/diagnostics",
                        null,
                        200);
        assertThat(stats.path("consistent").asBoolean()).isTrue();
        assertThat(
                        jdbc.queryForList(
                                """
                SELECT d.claim_id FROM claim_results d
                JOIN fulfillment_orders o ON o.id=d.order_id AND o.user_id=d.user_id AND o.campaign_id=d.campaign_id
                JOIN stock_ledger l ON l.order_id=o.id AND l.entry_type='LOCAL_ISSUE'
                JOIN user_vouchers v ON v.order_id=o.id AND v.user_id=o.user_id
                JOIN notifications n ON n.order_id=o.id AND n.voucher_id=v.id AND n.user_id=o.user_id
                WHERE d.campaign_id=? AND o.status='FULFILLED' AND v.status='UNUSED' AND n.channel='IN_APP'
                """,
                                String.class,
                                campaign))
                .containsExactlyInAnyOrderElementsOf(decided(campaign));
        for (String table : List.of("fulfillment_orders", "user_vouchers", "stock_ledger")) {
            assertThat(
                            jdbc.queryForObject(
                                    "SELECT COUNT(*) FROM " + table + " WHERE campaign_id=?",
                                    Long.class,
                                    campaign))
                    .as(table)
                    .isEqualTo(3);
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
                .setConsumerGroup(GROUP)
                .setAwaitDuration(Duration.ofSeconds(5))
                .setSubscriptionExpressions(Map.of(TOPIC, FilterExpression.SUB_ALL))
                .build();
    }

    private MessageView receive(SimpleConsumer consumer) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(40).toNanos();
        do {
            var messages = consumer.receive(1, Duration.ofSeconds(90));
            if (!messages.isEmpty()) return messages.getFirst();
        } while (System.nanoTime() < until);
        throw new AssertionError("Timed out waiting for a confirmed message or redelivery");
    }

    private static String body(MessageView message) {
        return StandardCharsets.UTF_8.decode(message.getBody().duplicate()).toString();
    }

    private ClaimCommand command(MessageView message) {
        return json.readValue(body(message), ClaimCommand.class);
    }

    // SimpleConsumer 不提供主动转死信接口。隔离测试使用同一 SDK 的原生 RPC，沿用收到的真实句柄。
    private static void sendToDeadLetter(SimpleConsumer consumer, MessageView message)
            throws Exception {
        var view = (MessageViewImpl) message;
        var request =
                ForwardMessageToDeadLetterQueueRequest.newBuilder()
                        .setGroup(Resource.newBuilder().setName(GROUP))
                        .setTopic(Resource.newBuilder().setName(TOPIC))
                        .setReceiptHandle(view.getReceiptHandle())
                        .setMessageId(view.getMessageId().toString())
                        .setDeliveryAttempt(view.getDeliveryAttempt())
                        .setMaxDeliveryAttempts(view.getDeliveryAttempt())
                        .build();
        var response =
                ((ClientImpl) consumer)
                        .getClientManager()
                        .forwardMessageToDeadLetterQueue(
                                view.getEndpoints(), request, Duration.ofSeconds(5))
                        .get(8, TimeUnit.SECONDS);
        assertThat(response.getStatus().getCode()).isEqualTo(Code.OK);
    }

    // 与 mq-dlq.ps1 相同，读取 Broker 存储的原文，核对后才允许重放。
    private static void replayArchived(String expected) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(45).toNanos();
        String dlq = "%DLQ%" + GROUP;
        while (true) {
            String output;
            try {
                output = MQ.admin("printMsg", "-n", "namesrv:9876", "-t", dlq, "-c", "UTF-8");
            } catch (IllegalStateException routing) {
                // Broker 新建的死信主题可能还没有向 NameServer 注册。
                if (System.nanoTime() >= until) throw routing;
                Thread.sleep(1000);
                continue;
            }
            var bodies =
                    output.lines()
                            .filter(line -> line.startsWith("MSGID: ") && line.contains(" BODY: "))
                            .map(line -> line.substring(line.indexOf(" BODY: ") + 7).trim())
                            .toList();
            if (bodies.isEmpty() && System.nanoTime() < until) {
                Thread.sleep(1000);
                continue;
            }
            assertThat(bodies).containsExactly(expected);
            String result =
                    MQ.admin(
                            "sendMessage",
                            "-n",
                            "namesrv:9876",
                            "-t",
                            TOPIC,
                            "-p",
                            bodies.getFirst());
            assertThat(result).contains("SEND_OK");
            return;
        }
    }
}
