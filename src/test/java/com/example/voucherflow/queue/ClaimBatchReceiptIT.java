package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.example.voucherflow.campaign.CampaignDtos.DraftRequest;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.example.voucherflow.support.SessionApi;
import io.lettuce.core.RedisCommandTimeoutException;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.servlet.Filter;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import org.aopalliance.intercept.MethodInterceptor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.jdbc.autoconfigure.JdbcConnectionDetails;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.core.PriorityOrdered;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.session.data.redis.RedisSessionRepository;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import tools.jackson.databind.JsonNode;
import vfload.InboxTimingProbe;

/** 同一事务提交 16 笔，只有偶数序号请求的回执阶段首次哈希写入会超时。 */
@ExtendWith(OutputCaptureExtension.class)
@Import(ClaimBatchReceiptIT.Fixture.class)
@TestPropertySource(
        properties = {
            "voucherflow.session-store=redis",
            "voucherflow.inventory.local-buckets=1",
            "voucherflow.inventory.unit-pool-publication-enabled=true",
            "voucherflow.messaging.inbox-producer-enabled=true",
            "voucherflow.messaging.inbox-route-enabled=true",
            "voucherflow.messaging.ticket-secret=isolated-batch-receipt-test-only-32-bytes",
            "voucherflow.messaging.inbox-capacity-per-campaign=16",
            "voucherflow.messaging.inbox-batch-lookup=true",
            "logging.level.vf.load.inboxBatch=DEBUG",
            "logging.level.vf.load.claimIngress=DEBUG"
        })
class ClaimBatchReceiptIT extends MySqlIntegrationTest {
    private static final int SIZE = 16;

    private record Customer(long id, SessionApi api) {}

    @TestConfiguration(proxyBeanMethods = false)
    static class Fixture {
        @Bean
        @ServiceConnection(name = "redis")
        GenericContainer<?> redis() {
            return new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);
        }

        @Bean
        @ConfigurationProperties("spring.datasource.hikari")
        InboxTimingProbe.TimedPool dataSource(JdbcConnectionDetails details) {
            var pool = new InboxTimingProbe.TimedPool();
            pool.setJdbcUrl(details.getJdbcUrl());
            pool.setUsername(details.getUsername());
            pool.setPassword(details.getPassword());
            return pool;
        }

        @Bean
        static SessionFault sessionFault() {
            return new SessionFault();
        }

        @Bean
        static BeanPostProcessor sessionProbe() {
            return InboxTimingProbe.inboxSessionTiming();
        }

        @Bean
        Filter selectFaults(SessionFault fault) {
            return (request, response, chain) -> {
                fault.armed.set(((HttpServletRequest) request).getHeader("X-Test-Timeout"));
                try {
                    chain.doFilter(request, response);
                } finally {
                    fault.armed.remove();
                }
            };
        }
    }

    // 装在诊断探针内层，只对 Spring Session 的 Redis 模板注入命令级超时。
    static class SessionFault implements BeanPostProcessor, PriorityOrdered {
        final ThreadLocal<String> armed = new ThreadLocal<>();
        final AtomicInteger receiptReads = new AtomicInteger();

        @Override
        public int getOrder() {
            return HIGHEST_PRECEDENCE;
        }

        @Override
        public Object postProcessAfterInitialization(Object bean, String name) {
            if (bean instanceof RedisSessionRepository sessions) {
                var redis = (RedisTemplate<?, ?>) sessions.getSessionRedisOperations();
                redis.setConnectionFactory(
                        (RedisConnectionFactory)
                                observe(
                                        redis.getRequiredConnectionFactory(),
                                        RedisConnectionFactory.class));
            }
            return bean;
        }

        private Object observe(Object target, Class<?> type) {
            var proxy = new ProxyFactory(target);
            proxy.setInterfaces(type);
            proxy.addAdvice(
                    (MethodInterceptor)
                            call -> {
                                switch (call.getMethod().getName()) {
                                    case "getConnection", "hashCommands", "scriptingCommands":
                                        return observe(
                                                call.proceed(), call.getMethod().getReturnType());
                                    case "hMSet", "hSet":
                                        if (ClaimIngressTiming.timingReceipt())
                                            failIfArmed("HASH_WRITE");
                                        break;
                                    case "hGetAll":
                                        if (ClaimIngressTiming.timingReceipt())
                                            receiptReads.incrementAndGet();
                                        break;
                                    case "evalSha", "eval":
                                        failIfArmed("TOUCH");
                                        break;
                                }
                                return call.proceed();
                            });
            return proxy.getProxy();
        }

        private void failIfArmed(String operation) {
            if (!operation.equals(armed.get())) return;
            armed.remove();
            throw new QueryTimeoutException(operation, new RedisCommandTimeoutException("test"));
        }
    }

    @Autowired ClaimInboxAdmission admission;
    @Autowired SessionFault fault;
    @Autowired ClaimInboxProcessor processor;
    @Autowired ClaimTickets tickets;
    @Autowired PlatformTransactionManager transactions;
    @Autowired MeterRegistry metrics;

    @Value("${voucherflow.demo-users.user-password}")
    String userPassword;

    @Value("${voucherflow.demo-users.admin-password}")
    String adminPassword;

    @Value("${voucherflow.redis-inbox-early-touch:true}")
    boolean early;

    @Test
    void mixedSessionWritesAfterOneCommit(CapturedOutput output) throws Exception {
        String base = "http://127.0.0.1:" + port;
        var admin = new SessionApi(base, "admin-demo", adminPassword);
        long campaign = draft(admin), gate = draft(admin);
        admin.call("POST", "/api/admin/campaigns/" + campaign + "/publish", null, 200);
        var customers = new ArrayList<Customer>();
        for (int i = 0; i < SIZE; i++) {
            String name = "batch-" + campaign + "-" + i;
            jdbc.update(
                    """
                    INSERT INTO users(username,password_hash,role)
                    SELECT ?,password_hash,role FROM users WHERE username='user-demo'
                    """,
                    name);
            long id =
                    jdbc.queryForObject("SELECT id FROM users WHERE username=?", Long.class, name);
            customers.add(new Customer(id, new SessionApi(base, name, userPassword)));
        }

        String claim = "/api/campaigns/" + campaign + "/claim";
        submitTogether(gate, customers, campaign);
        var routes =
                Pattern.compile(
                        "VF_INBOX_HTTP ((?:\\d+ ){12}).*?VF_CLAIM_ROUTE "
                                + campaign
                                + " (\\d+) (\\d+) ");
        await().atMost(Duration.ofSeconds(3))
                .until(() -> routes.matcher(output.getAll()).results().count() == SIZE);
        verifyBatch(output.getAll(), campaign, routes);
        if (early) assertThat(fault.receiptReads.get()).isZero();
        else assertThat(fault.receiptReads.get()).isPositive();

        assertThat(processor.process(campaign, 24)).isEqualTo(SIZE);
        String recover = "/api/me/claims/by-campaign/" + campaign + "?includeVoucher=true";
        for (int i = 0; i < SIZE; i++) {
            var owner = customers.get(i);
            var id = ClaimCommand.idFor(campaign, owner.id()).toString();
            var data = owner.api().call("GET", recover, null, 200);
            assertThat(data.path("claimId").asString()).isEqualTo(id);
            var voucher = data.path("voucher");
            assertThat(
                            jdbc.queryForObject(
                                    """
                    SELECT COUNT(*) FROM user_vouchers v
                    JOIN fulfillment_orders o ON o.id=v.order_id AND o.user_id=v.user_id AND o.campaign_id=v.campaign_id
                    WHERE v.campaign_id=? AND v.user_id=? AND v.id=? AND o.id=? AND v.store_id=?
                      AND v.redemption_code=? AND v.status='UNUSED' AND o.status='FULFILLED'
                    """,
                                    Long.class,
                                    campaign,
                                    owner.id(),
                                    voucher.path("id").asString(),
                                    data.path("orderId").asString(),
                                    testStoreId(),
                                    voucher.path("redemptionCode").asString()))
                    .isOne();
            var replay = owner.api().call("POST", claim, null, 202);
            assertThat(replay.path("claimId").asString()).isEqualTo(id);
            customers
                    .get((i + 1) % SIZE)
                    .api()
                    .call(
                            "GET",
                            "/api/me/claims/" + id + "?includeVoucher=true",
                            null,
                            404,
                            Map.of("X-Claim-Ticket", replay.path("ticket").asString()));
        }
        assertThat(processor.process(campaign, 24)).isZero();
        assertLedger(campaign, SIZE);

        // 同一账号和会话下，入队前的脚本超时应直接失败。重试才首次生成持久记录。
        if (early) {
            admin.call("POST", "/api/admin/campaigns/" + gate + "/publish", null, 200);
            var owner = customers.getFirst();
            String post = "/api/campaigns/" + gate + "/claim";
            owner.api().call("POST", post, null, 503, Map.of("X-Test-Timeout", "TOUCH"));
            assertLedger(gate, 0);
            verifyReceipt(owner, gate, owner.api().call("POST", post, null, 202));
            assertThat(processor.process(gate, 24)).isOne();
            assertLedger(gate, 1);
        }
    }

    private void assertLedger(long campaign, int expected) {
        for (String table :
                List.of("claim_inbox", "claim_results", "fulfillment_orders", "user_vouchers"))
            assertThat(
                            jdbc.queryForObject(
                                    "SELECT COUNT(*) FROM " + table + " WHERE campaign_id=?",
                                    Long.class,
                                    campaign))
                    .as(table)
                    .isEqualTo(expected);
    }

    private void verifyReceipt(Customer owner, long campaign, JsonNode data) {
        var id = ClaimCommand.idFor(campaign, owner.id());
        assertThat(data.path("claimId").asString()).isEqualTo(id.toString());
        assertThat(tickets.verifies(id, owner.id(), data.path("ticket").asString())).isTrue();
    }

    private void submitTogether(long gate, List<Customer> customers, long campaign)
            throws Exception {
        // 另一草稿行的排他锁让四个写线程依次等在 FOR SHARE，避免靠调度运气把 16 人凑到 5 ms 内。
        var batches = metrics.get("vf.claim.inbox.admission.batch.rows").summary();
        var depth = metrics.get("vf.claim.inbox.admission.queue.depth").gauge();
        var blocked = new ArrayList<Future<?>>();
        var first = new ArrayList<Future<JsonNode>>();
        String path = "/api/campaigns/" + campaign + "/claim";
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            new TransactionTemplate(transactions)
                    .executeWithoutResult(
                            status -> {
                                jdbc.queryForObject(
                                        "SELECT id FROM campaigns WHERE id=? FOR UPDATE",
                                        Long.class,
                                        gate);
                                for (int i = 0; i < 4; i++) {
                                    long before = batches.count(), user = customers.get(i).id();
                                    blocked.add(clients.submit(() -> admission.submit(gate, user)));
                                    await().pollInterval(Duration.ofMillis(5))
                                            .atMost(Duration.ofSeconds(1))
                                            .until(() -> batches.count() == before + 1);
                                }
                                for (int i = 0; i < SIZE; i++) {
                                    var owner = customers.get(i);
                                    boolean armed = i % 2 == 0;
                                    first.add(
                                            clients.submit(
                                                    () ->
                                                            owner.api()
                                                                    .call(
                                                                            "POST",
                                                                            path,
                                                                            null,
                                                                            armed && !early
                                                                                    ? 500
                                                                                    : 202,
                                                                            armed
                                                                                    ? Map.of(
                                                                                            "X-Test-Timeout",
                                                                                            "HASH_WRITE")
                                                                                    : Map.of())));
                                }
                                await().pollInterval(Duration.ofMillis(5))
                                        .atMost(Duration.ofSeconds(2))
                                        .until(() -> depth.value() == SIZE);
                            });
            for (var draft : blocked)
                assertThatThrownBy(draft::get).hasCauseInstanceOf(BusinessException.class);
            for (int i = 0; i < SIZE; i++) {
                var data = first.get(i).get();
                if (early || i % 2 == 1) verifyReceipt(customers.get(i), campaign, data);
                else assertThat(data.has("ticket")).isFalse();
            }
        }
    }

    private void verifyBatch(String output, long campaign, Pattern routes) {
        assertThat(output).containsPattern("VF_INBOX_BATCH " + campaign + " \\d+ 1 ok 16 ");
        var commits = new HashSet<Long>();
        var users = new HashSet<String>();
        var lines = routes.matcher(output);
        int failures = 0;
        while (lines.find()) {
            var t = Arrays.stream(lines.group(1).split(" ")).mapToLong(Long::parseLong).toArray();
            assertThat(users.add(lines.group(2))).isTrue();
            commits.add(t[2]);
            assertThat(t[2]).isPositive().isLessThanOrEqualTo(t[3]);
            assertThat(t[3]).isLessThanOrEqualTo(t[4]);
            if (early) {
                assertThat(t[0]).isPositive().isLessThanOrEqualTo(t[1]);
                assertThat(t[1]).isLessThan(t[2]);
                assertThat(t[5]).isZero();
            } else {
                assertThat(t[5]).isBetween(t[4], t[8]);
            }
            if ("500".equals(lines.group(3))) {
                failures++;
                assertThat(lines.group())
                        .contains("VF_SESSION_FAILURE SESSION_BEFORE_FLUSH HASH_WRITE TIMEOUT");
                assertThat(t[6]).isZero(); // 在连接层抛出，不能伪造命令发出或回调时间。
                assertThat(t[7]).isZero();
                assertThat(t[9]).isOne();
                assertThat(t[10]).isZero();
            } else {
                assertThat(t[9]).isZero();
                assertThat(t[10]).isBetween(early ? t[4] : t[8], t[11]);
            }
        }
        assertThat(commits).hasSize(1);
        assertThat(users).hasSize(SIZE);
        assertThat(failures).isEqualTo(early ? 0 : SIZE / 2);
    }

    private long draft(SessionApi admin) throws Exception {
        var now = Instant.now();
        var request =
                new DraftRequest(
                        "同批回执",
                        "",
                        SIZE + 1,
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
                        2,
                        ClaimDispatch.SQL_INBOX);
        return Long.parseLong(
                admin.call("POST", "/api/admin/campaigns", request, 201).path("id").asString());
    }
}
