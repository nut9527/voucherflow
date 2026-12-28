package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.example.voucherflow.campaign.CampaignDtos.DraftRequest;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.example.voucherflow.support.SessionApi;
import io.lettuce.core.RedisCommandTimeoutException;
import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.WriteListener;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.servlet.http.HttpServletResponseWrapper;
import java.io.IOException;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import org.aopalliance.intercept.MethodInterceptor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.aop.framework.Advised;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.core.Ordered;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.session.Session;
import org.springframework.session.SessionRepository;
import org.springframework.test.context.TestPropertySource;
import org.springframework.web.filter.OncePerRequestFilter;
import org.testcontainers.containers.GenericContainer;
import tools.jackson.databind.ObjectMapper;
import vfload.InboxTimingProbe;
import vfload.IsolatedSessionRedis;

/** 真实 HTTP、会话和发券事务。仅在隔离测试中注入受理前读取和受理后响应故障。 */
@ExtendWith(OutputCaptureExtension.class)
@Import(IsolatedSessionRedis.class)
@TestPropertySource(
        properties = {
            "voucherflow.session-store=redis",
            "voucherflow.redis-inbox-early-touch=false",
            "voucherflow.inventory.local-buckets=1",
            "voucherflow.inventory.unit-pool-publication-enabled=true",
            "voucherflow.messaging.inbox-producer-enabled=true",
            "voucherflow.messaging.inbox-route-enabled=true",
            "voucherflow.messaging.ticket-secret=isolated-receipt-recovery-test-only-32-bytes",
            "voucherflow.messaging.inbox-capacity-per-campaign=2",
            "voucherflow.messaging.status-cache-enabled=true",
            "voucherflow.messaging.result-voucher-batch-size=16",
            "logging.level.vf.load.claimIngress=DEBUG"
        })
class ClaimReceiptRecoveryIT extends MySqlIntegrationTest {
    enum Failure {
        SESSION_BEFORE_FLUSH,
        SAVE_THEN_READ,
        WRITE,
        SESSION_AFTER_FLUSH
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class Faults {
        @Bean
        static Filter loadEntryProbe() {
            return InboxTimingProbe.loadEntryProbe();
        }

        @Bean
        static BeanPostProcessor sessionProbe() {
            return InboxTimingProbe.inboxSessionTiming();
        }

        @Bean
        @ServiceConnection(name = "redis")
        GenericContainer<?> redis() {
            return new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);
        }

        @Bean
        WriteCut writeCut() {
            return new WriteCut();
        }
    }

    // 在诊断过滤器外截断正文，保留客户端实际收到的 HTTP 状态和一个字节。
    static final class WriteCut extends OncePerRequestFilter implements Ordered {
        final AtomicBoolean armed = new AtomicBoolean();

        @Override
        public int getOrder() {
            return Ordered.HIGHEST_PRECEDENCE;
        }

        @Override
        protected void doFilterInternal(
                HttpServletRequest request, HttpServletResponse response, FilterChain chain)
                throws IOException, ServletException {
            if (!armed.get() || !request.getRequestURI().endsWith("/claim")) {
                chain.doFilter(request, response);
                return;
            }
            var target = response.getOutputStream();
            chain.doFilter(
                    request,
                    new HttpServletResponseWrapper(response) {
                        final ServletOutputStream cut =
                                new ServletOutputStream() {
                                    @Override
                                    public boolean isReady() {
                                        return target.isReady();
                                    }

                                    @Override
                                    public void setWriteListener(WriteListener listener) {
                                        target.setWriteListener(listener);
                                    }

                                    @Override
                                    public void write(int b) throws IOException {
                                        if (ClaimIngressTiming.timingReceipt()
                                                && armed.compareAndSet(true, false)) {
                                            response.setContentLength(2);
                                            response.setHeader("Connection", "close");
                                            target.write(b);
                                            target.flush();
                                        }
                                        throw new IOException("test interrupted receipt");
                                    }
                                };

                        @Override
                        public ServletOutputStream getOutputStream() {
                            return cut;
                        }
                    });
        }
    }

    @Autowired SessionRepository<?> sessions;
    @Autowired StringRedisTemplate redis;
    @Autowired WriteCut cut;
    @Autowired ClaimInboxProcessor processor;
    @Autowired ObjectMapper json;

    @Value("${voucherflow.demo-users.user-password}")
    String userPassword;

    @Value("${voucherflow.demo-users.admin-password}")
    String adminPassword;

    @Test
    void sessionReadTimeoutIsVisibleBeforeTheControllerAndRetryIssuesOnlyOnce(CapturedOutput output)
            throws Exception {
        String base = "http://127.0.0.1:" + port;
        long campaign = publish(new SessionApi(base, "admin-demo", adminPassword));
        var self = new SessionApi(base, "user-demo", userPassword);
        String claim = "/api/campaigns/" + campaign + "/claim";
        var armed = new AtomicBoolean(true);
        MethodInterceptor timeout =
                call -> {
                    if ("findById".equals(call.getMethod().getName())
                            && armed.compareAndSet(true, false))
                        throw new QueryTimeoutException(
                                "test session read",
                                new RedisCommandTimeoutException("test timeout"));
                    return call.proceed();
                };
        var proxy = (Advised) sessions;
        proxy.addAdvice(timeout);
        try {
            var first =
                    self.exchange(
                            "POST",
                            claim,
                            null,
                            Map.of("X-VF-Load-Sequence", "901"),
                            BodyHandlers.ofString());
            assertThat(armed.get()).isFalse();
            assertThat(first.statusCode()).isEqualTo(503);
            assertThat(first.headers().firstValue("Retry-After")).contains("1");
            assertThat(json.readTree(first.body()).path("code").asString())
                    .isEqualTo("SYSTEM_BUSY");
        } finally {
            proxy.removeAdvice(timeout);
        }
        // 此处故障在仓库入口，未发出 Redis 命令。不能伪造配对时间或领取路由。
        var failed = Pattern.compile("VF_SESSION_READ 901 1 [0-9]+ TIMEOUT -");
        await().atMost(Duration.ofSeconds(3)).until(() -> failed.matcher(output.getAll()).find());
        assertThat(output.getAll().contains("VF_CLAIM_ROUTE " + campaign + " ")).isFalse();
        assertThat(count("claim_inbox", campaign)).isZero();
        assertThat(count("user_vouchers", campaign)).isZero();

        var retry = self.call("POST", claim, null, 202, Map.of("X-VF-Load-Sequence", "902"));
        // Spring Session can read again after durable admission when committing the response.
        var hit = Pattern.compile("VF_SESSION_READ 902 [1-9][0-9]* [0-9]+ HIT READ:");
        await().atMost(Duration.ofSeconds(3)).until(() -> hit.matcher(output.getAll()).find());
        assertThat(processor.process(campaign, 24)).isOne();
        var result = self.call("GET", "/api/me/claims/by-campaign/" + campaign, null, 200);
        assertThat(result.path("claimId").asString()).isEqualTo(retry.path("claimId").asString());
        assertThat(result.path("status").asString()).isEqualTo("FULFILLED");
        assertThat(count("claim_inbox", campaign)).isOne();
        assertThat(count("user_vouchers", campaign)).isOne();
    }

    @ParameterizedTest
    @EnumSource(Failure.class)
    void recoverWithoutAnAcknowledgement(Failure failure, CapturedOutput output) throws Exception {
        String base = "http://127.0.0.1:" + port;
        long campaign = publish(new SessionApi(base, "admin-demo", adminPassword));
        long owner =
                jdbc.queryForObject("SELECT id FROM users WHERE username='user-demo'", Long.class);
        String id = ClaimCommand.idFor(campaign, owner).toString();
        String claim = "/api/campaigns/" + campaign + "/claim";
        String path = "/api/me/claims/by-campaign/" + campaign;
        String recover = path + "?includeVoucher=true";
        var self = new SessionApi(base, "user-demo", userPassword);
        var originalSession = new AtomicReference<String>();
        // 保存前清空了请求内的会话缓存。写错误响应时再次查询会话也可能超时。
        var saves = new AtomicInteger();
        var failedRead = new AtomicBoolean();
        MethodInterceptor timeout =
                call -> {
                    if (failure == Failure.SAVE_THEN_READ
                            && saves.get() > 0
                            && ClaimIngressTiming.timingReceipt()
                            && "findById".equals(call.getMethod().getName())
                            && failedRead.compareAndSet(false, true))
                        throw new QueryTimeoutException(
                                "test receipt session read",
                                new RedisCommandTimeoutException("test timeout"));
                    if ("save".equals(call.getMethod().getName())
                            && ClaimIngressTiming.timingReceipt()) {
                        originalSession.compareAndSet(
                                null, ((Session) call.getArguments()[0]).getId());
                        int save = saves.incrementAndGet();
                        if (((failure == Failure.SESSION_BEFORE_FLUSH
                                                || failure == Failure.SAVE_THEN_READ)
                                        && save == 1)
                                || (failure == Failure.SESSION_AFTER_FLUSH && save == 2)) {
                            throw new QueryTimeoutException(
                                    "test session save",
                                    new RedisCommandTimeoutException("test timeout"));
                        }
                    }
                    return call.proceed();
                };
        var proxy = (Advised) sessions;
        proxy.addAdvice(timeout);
        cut.armed.set(failure == Failure.WRITE);
        try {
            var first = self.exchange("POST", claim, null, Map.of(), BodyHandlers.ofInputStream());
            try (var body = first.body()) {
                if (failure == Failure.SAVE_THEN_READ) {
                    assertThat(failedRead.get()).isTrue();
                    assertThat(first.statusCode()).isEqualTo(503);
                    var error = json.readTree(body);
                    assertThat(error.path("code").asString()).isEqualTo("SYSTEM_BUSY");
                    assertThat(error.path("data").has("ticket")).isFalse();
                } else if (failure != Failure.SESSION_BEFORE_FLUSH) {
                    assertThat(first.statusCode()).isEqualTo(202);
                    assertThat(body.read()).isEqualTo((int) '{');
                    assertThatThrownBy(body::readAllBytes).isInstanceOf(IOException.class);
                } else {
                    assertThat(first.statusCode()).isEqualTo(500);
                    assertThat(json.readTree(body).path("data").has("ticket")).isFalse();
                }
            }
            var stage = failure == Failure.SAVE_THEN_READ ? Failure.SESSION_BEFORE_FLUSH : failure;
            int routeStatus = first.statusCode();
            String prefix =
                    "VF_RECEIPT_FAILURE "
                            + stage
                            + " VF_CLAIM_ROUTE "
                            + campaign
                            + " "
                            + owner
                            + " ";
            await().atMost(Duration.ofSeconds(3))
                    .until(() -> output.getAll().contains(prefix + routeStatus + " "));
        } finally {
            cut.armed.set(false);
            proxy.removeAdvice(timeout);
        }
        assertThat(count("claim_inbox", campaign)).isOne();
        assertThat(count("user_vouchers", campaign)).isZero();
        var pending = self.exchange("GET", recover, null, Map.of(), BodyHandlers.ofString());
        assertThat(pending.statusCode()).isEqualTo(200);
        assertThat(pending.headers().firstValue("Retry-After")).contains("1");
        var queued = json.readTree(pending.body()).path("data");
        assertThat(queued.path("claimId").asString()).isEqualTo(id);
        assertThat(queued.path("status").asString()).isEqualTo("QUEUED");
        assertThat(queued.has("voucher")).isFalse();
        assertThat(self.call("POST", claim, null, 202).path("claimId").asString()).isEqualTo(id);
        assertThat(processor.process(campaign, 24)).isOne();

        // 分别验证主动注销和 Redis 会话过期。过期时客户端仍持有原 Cookie。
        assertThat(originalSession.get() != null).isTrue();
        if (failure == Failure.WRITE) {
            assertThat(
                            redis.expireAt(
                                    "vf:session:sessions:" + originalSession.get(), Instant.EPOCH))
                    .isTrue();
        } else {
            self.call("POST", "/api/auth/logout", null, 200);
        }
        assertThat(sessions.findById(originalSession.get()) == null).isTrue();
        self.call("GET", recover, null, 401);
        String otherName = "other-" + campaign;
        jdbc.update(
                """
                INSERT INTO users(username,password_hash,role)
                SELECT ?,password_hash,role FROM users WHERE username='user-demo'
                """,
                otherName);
        var other = new SessionApi(base, otherName, userPassword);
        other.call("GET", recover + "&userId=" + owner, null, 404);
        other.call("GET", "/api/me/claims/" + id + "?includeVoucher=true", null, 404);

        var fresh = new SessionApi(base, "user-demo", userPassword);
        assertThat(fresh.call("GET", path, null, 200).has("voucher")).isFalse();
        var result = fresh.exchange("GET", recover, null, Map.of(), BodyHandlers.ofString());
        assertThat(result.statusCode()).isEqualTo(200);
        assertThat(result.headers().firstValue("Cache-Control")).contains("no-store, private");
        assertThat(result.headers().firstValue("Retry-After")).isEmpty();
        var data = json.readTree(result.body()).path("data");
        assertThat(data.path("status").asString()).isEqualTo("FULFILLED");
        assertThat(data.path("claimId").asString()).isEqualTo(id);
        var voucher = data.path("voucher");
        assertThat(voucher.path("id")).isEqualTo(data.path("voucherId"));
        assertThat(voucher.path("orderId")).isEqualTo(data.path("orderId"));
        assertThat(voucher.path("campaignId").asString()).isEqualTo(Long.toString(campaign));
        assertThat(voucher.path("status").asString()).isEqualTo("UNUSED");
        assertThat(voucher.path("redemptionCode").asString().isBlank()).isFalse();
        assertThat(fresh.call("POST", claim, null, 202).path("claimId").asString()).isEqualTo(id);
        assertThat(processor.process(campaign, 24)).isZero();
        assertThat(fresh.call("GET", recover, null, 200).path("voucher").equals(voucher)).isTrue();
        for (String table :
                new String[] {
                    "claim_inbox", "claim_results", "fulfillment_orders", "user_vouchers"
                }) assertThat(count(table, campaign)).as(table).isOne();
        assertThat(
                        jdbc.queryForObject(
                                """
                SELECT COUNT(*) FROM user_vouchers v
                JOIN fulfillment_orders o ON o.id=v.order_id AND o.user_id=v.user_id AND o.campaign_id=v.campaign_id
                WHERE v.campaign_id=? AND v.user_id=? AND v.id=? AND v.order_id=? AND v.store_id=?
                  AND v.status='UNUSED' AND v.expires_at>UTC_TIMESTAMP(3) AND o.status='FULFILLED'
                  AND v.redemption_code=?
                """,
                                Long.class,
                                campaign,
                                owner,
                                voucher.path("id").asString(),
                                voucher.path("orderId").asString(),
                                testStoreId(),
                                voucher.path("redemptionCode").asString()))
                .isOne();
    }

    private long publish(SessionApi admin) throws Exception {
        var now = Instant.now();
        var draft =
                new DraftRequest(
                        "回执恢复",
                        "",
                        2,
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
        String id = admin.call("POST", "/api/admin/campaigns", draft, 201).path("id").asString();
        admin.call("POST", "/api/admin/campaigns/" + id + "/publish", null, 200);
        return Long.parseLong(id);
    }

    private long count(String table, long campaign) {
        return jdbc.queryForObject(
                "SELECT COUNT(*) FROM " + table + " WHERE campaign_id=?", Long.class, campaign);
    }
}
