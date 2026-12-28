package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.campaign.CampaignReadService;
import com.example.voucherflow.common.ApiResponse;
import com.example.voucherflow.identity.CurrentUser;
import com.example.voucherflow.identity.LoginPrincipal;
import com.example.voucherflow.identity.model.Role;
import com.example.voucherflow.issuance.ClaimController;
import com.example.voucherflow.issuance.ClaimService;
import com.example.voucherflow.protection.ClaimAdmissionService;
import com.example.voucherflow.protection.RateLimitProperties;
import com.example.voucherflow.protection.RedisRateLimiter;
import com.example.voucherflow.protection.SqlAdmissionBudget;
import com.example.voucherflow.protection.SqlAdmissionProperties;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.example.voucherflow.support.SessionApi;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.context.TestPropertySource;
import tools.jackson.databind.ObjectMapper;

/** 两个控制器实例独立准入、提交和回查，真实 Redis 与 MySQL 共享。固定逻辑时间只验证规则，不测吞吐。 */
@Import(SqlAdmissionIT.Peers.class)
@TestPropertySource(
        properties = {
            // 关闭后台的反馈采样。测试的两个控制器显式使用 ENFORCE，固定生产配置的满速额度。
            "voucherflow.sql-admission.mode=off",
            "voucherflow.cache.enabled=true",
            "voucherflow.inventory.unit-pool-publication-enabled=true",
            "voucherflow.messaging.inbox-producer-enabled=true",
            "voucherflow.messaging.inbox-route-enabled=true",
            "voucherflow.messaging.inbox-capacity-per-campaign=512",
            "voucherflow.messaging.ticket-secret=sql-burst-test-only-at-least-32-bytes"
        })
class SqlGlobalBurstIT extends MySqlIntegrationTest {
    private static final int RATE = 720;
    private static final int BURST = 144;
    private static final String PREFIX = SqlAdmissionBudget.PREFIX + "enforce:";
    private static final RateLimitProperties LIMITS =
            new RateLimitProperties(
                    true, 2, 100, 30, Duration.ofSeconds(1), Duration.ofMinutes(1), 1300, 1300);

    @Autowired StringRedisTemplate redis;
    @Autowired AutowireCapableBeanFactory beans;
    @Autowired ClaimService claims;
    @Autowired CampaignReadService campaigns;
    @Autowired CurrentUser current;
    @Autowired ClaimQueueGateway gateway;
    @Autowired ClaimDecisions decisions;
    @Autowired ClaimTickets tickets;
    @Autowired ObjectMapper json;

    @Value("${voucherflow.demo-users.admin-password}")
    String password;

    private volatile int elapsedMs;

    // 仅为本试验的限流连接固定 Redis TIME，延长测试键寿命，避免真实调度或 GC 令桶提前过期。
    // 余额完全由生产脚本初始化、扣减和补充，两个入口使用同一逻辑时间。
    private StringRedisTemplate admissionRedis() {
        return new StringRedisTemplate(redis.getConnectionFactory()) {
            @Override
            public <T> T execute(RedisScript<T> script, List<String> keys, Object... args) {
                String clock =
                        """
                    local real = redis
                    local redis = {pcall = real.pcall, call = function(command, ...)
                        if command == 'TIME' then return {1700000000, %d} end
                        if command == 'PEXPIRE' then return real.call(command, (...), 60000) end
                        return real.call(command, ...)
                    end}
                    """
                                .formatted(elapsedMs * 1000);
                return super.execute(
                        new DefaultRedisScript<>(
                                clock + script.getScriptAsString(), script.getResultType()),
                        keys,
                        args);
            }
        };
    }

    private record Entry(ClaimController controller, SimpleMeterRegistry metrics) {
        long count(String reason) {
            return (long)
                    metrics.get("vf.claim.sql.admission").tag("reason", reason).counter().count();
        }
    }

    private Entry entry(ClaimInboxAdmission inbox) throws Exception {
        var meters = new SimpleMeterRegistry();
        var client = admissionRedis();
        var budget =
                new SqlAdmissionBudget(
                        client,
                        new SqlAdmissionProperties(
                                SqlAdmissionProperties.Mode.ENFORCE, RATE, BURST),
                        meters);
        var admission =
                new ClaimAdmissionService(
                        LIMITS, new RedisRateLimiter(client, meters), meters, budget);
        return new Entry(
                new ClaimController(
                        claims, admission, campaigns, current, gateway, decisions, inbox),
                meters);
    }

    private long publish(int stock) throws Exception {
        var admin = new SessionApi("http://127.0.0.1:" + port, "admin-demo", password);
        var now = Instant.now();
        var draft =
                json.createObjectNode()
                        .put("name", "SQL global " + stock)
                        .put("totalStock", stock)
                        .put("startAt", now.minusSeconds(10).toString())
                        .put("endAt", now.plusSeconds(120).toString())
                        .put("redeemEndAt", now.plusSeconds(240).toString())
                        .put("storeId", testStoreId())
                        .put("redeemableItem", "coffee")
                        .put("usageRules", "once")
                        .put("fulfillmentMode", "LOCAL")
                        .put("claimMode", "QUEUED")
                        .put("claimEngineVersion", 2)
                        .put("claimDispatch", "SQL_INBOX");
        String id = admin.call("POST", "/api/admin/campaigns", draft, 201).path("id").asString();
        admin.call("POST", "/api/admin/campaigns/" + id + "/publish", null, 200);
        return Long.parseLong(id);
    }

    private record Reply(int entry, long user, ClaimQueueGateway.Receipt receipt) {}

    private Reply submit(Entry[] entries, int index, long user, long campaign) {
        var principal = new LoginPrincipal(user, "burst-" + user, Role.USER, "unused");
        var context = SecurityContextHolder.createEmptyContext();
        context.setAuthentication(
                new UsernamePasswordAuthenticationToken(
                        principal, null, principal.getAuthorities()));
        SecurityContextHolder.setContext(context);
        try {
            var response = entries[index].controller().claim(campaign);
            var body = (ApiResponse<?>) response.getBody();
            if (response.getStatusCode().value() == 429) {
                assertThat(body.code()).isEqualTo("RATE_LIMITED");
                return new Reply(index, user, null);
            }
            assertThat(response.getStatusCode().value()).isEqualTo(202);
            var receipt = (ClaimQueueGateway.Receipt) body.data();
            var id = ClaimCommand.idFor(campaign, user);
            assertThat(receipt.claimId()).isEqualTo(id.toString());
            assertThat(tickets.verifies(id, user, receipt.ticket())).isTrue();
            return new Reply(index, user, receipt);
        } finally {
            SecurityContextHolder.clearContext();
        }
    }

    @Test
    @Timeout(90)
    void twoEntrancesDrainTheDefaultBucketRecoverAcrossPeersAndRefillForAQuietCampaign(
            @Autowired ClaimInboxAdmission firstInbox) throws Exception {
        long hot = publish(512);
        long quiet = publish(4);
        jdbc.batchUpdate(
                "INSERT INTO users(username,password_hash,role) VALUES(?,'unused','USER')",
                IntStream.range(0, BURST * 2).mapToObj(i -> new Object[] {"burst-" + i}).toList());
        var users =
                jdbc.queryForList(
                        "SELECT id FROM users WHERE username LIKE 'burst-%' ORDER BY id",
                        Long.class);
        assertThat(users).hasSize(BURST * 2);
        redis.opsForValue().set(SqlAdmissionBudget.RATE, Integer.toString(RATE));
        var secondInbox = beans.createBean(ClaimInboxAdmission.class);
        try (var pool = Executors.newFixedThreadPool(16)) {
            var entries = new Entry[] {entry(firstInbox), entry(secondInbox)};
            var start = new CountDownLatch(1);
            var ready = new CountDownLatch(16);
            var calls = new ArrayList<Future<Reply>>();
            for (int i = 0; i < users.size(); i++) {
                int index = i % 2;
                long user = users.get(i);
                calls.add(
                        pool.submit(
                                () -> {
                                    ready.countDown();
                                    assertThat(start.await(10, TimeUnit.SECONDS)).isTrue();
                                    return submit(entries, index, user, hot);
                                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            var accepted = new ArrayList<Reply>();
            for (var call : calls) {
                var result = call.get(20, TimeUnit.SECONDS);
                if (result.receipt() != null) accepted.add(result);
            }
            assertThat(accepted).hasSize(BURST);
            assertThat(entries[0].count("share")).isPositive();
            assertThat(entries[1].count("share")).isPositive();
            var perEntry = List.of(entries[0].count("share"), entries[1].count("share"));
            assertThat(perEntry.getFirst() + perEntry.getLast()).isEqualTo(BURST);
            long rejected = entries[0].count("global") + entries[1].count("global");
            assertThat(rejected).isEqualTo(users.size() - BURST);
            assertThat(entries[0].count("campaign") + entries[1].count("campaign")).isZero();
            assertThat(redis.opsForHash().get(PREFIX + "global", "tokens")).isEqualTo("0");
            var prior = accepted.getFirst();
            int other = 1 - prior.entry();
            long before = entries[other].count("global");
            var retry = submit(entries, other, prior.user(), hot);
            assertThat(entries[other].count("global")).isEqualTo(before + 1);
            assertThat(retry.receipt()).isEqualTo(prior.receipt());
            assertThat(rows(hot)).isEqualTo(BURST);
            // 小活动尚有独立份额，此时全局额度为零。2ms 后自然补充 1.44 个令牌。
            assertThat(submit(entries, 0, prior.user(), quiet).receipt()).isNull();
            assertThat(redis.hasKey(PREFIX + "campaign:" + quiet)).isFalse();
            assertThat(rows(quiet)).isZero();
            elapsedMs = 2;
            assertThat(submit(entries, 1, prior.user(), quiet).receipt()).isNotNull();
            assertThat(rows(quiet)).isOne();
            var remaining =
                    Double.parseDouble(
                            (String) redis.opsForHash().get(PREFIX + "global", "tokens"));
            assertThat(remaining).isBetween(0.43999, 0.44001);
            var report =
                    Map.ofEntries(
                            Map.entry("rate", RATE),
                            Map.entry("burst", BURST),
                            Map.entry("requests", users.size()),
                            Map.entry("global429", rejected),
                            Map.entry("allowedByEntry", perEntry),
                            Map.entry("accepted", accepted.size()),
                            Map.entry("campaign429", 0),
                            Map.entry("hotRowsAfterReplay", rows(hot)),
                            Map.entry("sameSignedReceipt", retry.receipt().equals(prior.receipt())),
                            Map.entry(
                                    "quiet",
                                    Map.of(
                                            "before",
                                            429,
                                            "after",
                                            202,
                                            "refillMs",
                                            elapsedMs,
                                            "remaining",
                                            remaining)),
                            Map.entry("timeSource", "fixed Lua TIME, extended TTL"));
            var directory = Files.createDirectories(Path.of("target/sql-global-burst"));
            Files.writeString(
                    directory.resolve("result.json"),
                    json.writerWithDefaultPrettyPrinter().writeValueAsString(report));
            System.out.println("SQL_GLOBAL_BURST " + json.writeValueAsString(report));
        } finally {
            secondInbox.stop();
        }
    }

    private int rows(long campaign) {
        return jdbc.queryForObject(
                "SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=?", Integer.class, campaign);
    }
}
