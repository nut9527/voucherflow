package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.voucherflow.protection.AdmissionException;
import com.example.voucherflow.protection.ClaimAdmissionService;
import com.example.voucherflow.protection.RateLimitProperties;
import com.example.voucherflow.protection.RedisRateLimiter;
import com.example.voucherflow.protection.SqlAdmissionBudget;
import com.example.voucherflow.protection.SqlAdmissionProperties;
import com.example.voucherflow.protection.SqlAdmissionProperties.Mode;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.example.voucherflow.support.SessionApi;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.containers.GenericContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@TestPropertySource(
        properties = {
            "voucherflow.sql-admission.mode=off",
            "voucherflow.inventory.local-buckets=1",
            "voucherflow.inventory.unit-pool-publication-enabled=true",
            "voucherflow.messaging.inbox-producer-enabled=true",
            "voucherflow.messaging.inbox-route-enabled=true",
            "voucherflow.messaging.inbox-capacity-per-campaign=4",
            "voucherflow.messaging.ticket-secret=sql-admission-test-only-at-least-32-bytes"
        })
class SqlAdmissionIT extends MySqlIntegrationTest {
    @TestConfiguration(proxyBeanMethods = false)
    static class Peers {
        @Bean
        @ServiceConnection(name = "redis")
        GenericContainer<?> redis() {
            return new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);
        }
    }

    @Autowired StringRedisTemplate redis;
    @Autowired ObjectProvider<ClaimQueueMetrics> collector;
    @Autowired MeterRegistry app;
    @Autowired ClaimInboxProcessor processor;
    @Autowired ClaimInboxAdmission inbox;
    @Autowired ObjectMapper json;

    @Value("${voucherflow.demo-users.admin-password}")
    String password;

    @BeforeEach
    void clearTestBuckets() {
        var keys =
                new ArrayList<>(
                        List.of(
                                SqlCapacityFeedback.SAMPLES,
                                SqlAdmissionBudget.RATE,
                                SqlCapacityFeedback.HISTORY));
        for (var mode : List.of("observe:", "enforce:")) {
            for (var bucket :
                    List.of("global", "active", "campaign:1", "campaign:2", "campaign:3")) {
                keys.add(SqlAdmissionBudget.PREFIX + mode + bucket);
            }
        }
        redis.delete(keys);
    }

    // 在专用 Redis 上执行原脚本。只在本测试调用内固定 TIME，避免依赖线程能否正好在秒边界调度。
    private final DefaultRedisScript<List> feedbackScript = feedbackScript();

    private static DefaultRedisScript<List> feedbackScript() {
        try {
            var script =
                    new ClassPathResource("redis/sql-feedback.lua")
                            .getContentAsString(StandardCharsets.UTF_8);
            return new DefaultRedisScript<>(
                    """
                    local realCall = redis.call
                    local redis = {call = function(cmd, ...)
                        if cmd == 'TIME' then return {ARGV[11], '125000'} end
                        return realCall(cmd, ...)
                    end}
                    """
                            + script,
                    List.class);
        } catch (java.io.IOException ex) {
            throw new java.io.UncheckedIOException(ex);
        }
    }

    private JsonNode step(
            String policy,
            int second,
            int commits,
            int errors,
            int waiting,
            int borrowMicros,
            int pending,
            int age) {
        return step(policy, second, commits, errors, waiting, borrowMicros, pending, age, 0);
    }

    private JsonNode step(
            String policy,
            int second,
            int commits,
            int errors,
            int waiting,
            int borrowMicros,
            int pending,
            int age,
            int saturated) {
        redis.execute(
                feedbackScript,
                List.of(
                        SqlCapacityFeedback.SAMPLES,
                        SqlAdmissionBudget.RATE,
                        SqlCapacityFeedback.HISTORY),
                Integer.toString(commits),
                Integer.toString(errors),
                Integer.toString(waiting),
                "1",
                Integer.toString(borrowMicros),
                Integer.toString(pending),
                Integer.toString(age),
                "720",
                policy,
                Integer.toString(saturated),
                Integer.toString(1_700_000_000 + second));
        return json.readTree(redis.opsForList().index(SqlCapacityFeedback.HISTORY, -1));
    }

    @Test
    void pressureSuspendsBorrowingAcrossEntrancesWhileProtectingTheQuietCampaign()
            throws Exception {
        String source =
                new ClassPathResource("redis/sql-admission.lua")
                        .getContentAsString(StandardCharsets.UTF_8);
        var script =
                new DefaultRedisScript<>(
                        source.replace("redis.call('TIME')", "{100, ARGV[5]}"), String.class);
        String prefix = SqlAdmissionBudget.PREFIX + "enforce:";
        String global = prefix + "global", active = prefix + "active";
        var hot = List.of(SqlAdmissionBudget.RATE, global, active, prefix + "campaign:1");
        var quiet = List.of(SqlAdmissionBudget.RATE, global, active, prefix + "campaign:2");
        redis.opsForValue().set(SqlAdmissionBudget.RATE, "100");
        redis.opsForZSet().add(active, "2", 100000);
        redis.opsForZSet().add(active, "3", 100000);
        redis.opsForHash().putAll(global, java.util.Map.of("time", "100000", "tokens", "90"));
        redis.opsForHash().putAll(hot.getLast(), java.util.Map.of("time", "100000", "tokens", "0"));
        assertThat(redis.execute(script, hot, "100", "100", "1", "1", "0")).isEqualTo("campaign");
        // The second entrance has not observed local pressure. Its hot request cannot borrow
        // either.
        assertThat(redis.execute(script, hot, "100", "100", "1", "0", "31000"))
                .isEqualTo("campaign");
        assertThat(redis.opsForHash().get(global, "tokens")).isEqualTo("90");
        assertThat(redis.execute(script, quiet, "100", "100", "2", "0", "31000"))
                .isEqualTo("share");
        assertThat(redis.execute(script, hot, "100", "100", "1", "0", "40000")).isEqualTo("share");
        redis.opsForHash().putAll(hot.getLast(), java.util.Map.of("time", "100200", "tokens", "0"));
        assertThat(redis.execute(script, hot, "100", "100", "1", "0", "200000"))
                .isEqualTo("borrow");
        // Severe pressure uses 25 / 3 per second. A weaker signal cannot immediately replenish at
        // 75 / 3.
        assertThat(redis.execute(script, hot, "100", "100", "1", "2", "200000"))
                .isEqualTo("campaign");
        assertThat(redis.execute(script, hot, "100", "100", "1", "1", "250000"))
                .isEqualTo("campaign");
        assertThat(redis.execute(script, quiet, "100", "100", "2", "0", "250000"))
                .isEqualTo("share");
        assertThat(redis.execute(script, hot, "100", "100", "1", "0", "321000")).isEqualTo("share");
        assertThat(redis.execute(script, hot, "100", "100", "1", "0", "321000"))
                .isEqualTo("campaign");
        redis.opsForHash().putAll(hot.getLast(), java.util.Map.of("time", "100450", "tokens", "0"));
        assertThat(redis.execute(script, hot, "100", "100", "1", "0", "450000"))
                .isEqualTo("borrow");
        assertThat(redis.opsForValue().get(SqlAdmissionBudget.RATE)).isEqualTo("100");
    }

    @Test
    void ingressTimeoutsAggregateByCompletedSecondAndOnlyChangeBalanced() {
        for (String policy : List.of("legacy", "balanced")) {
            clearTestBuckets();
            step(policy, 0, 0, 0, 0, 0, 0, 0, 40);
            step(policy, 0, 0, 0, 0, 0, -1, -1, 33);
            var cut = step(policy, 1, 0, 0, 0, 0, 0, 0, 72);
            assertThat(cut.path("ingressSaturatedLast").asInt()).isEqualTo(73);
            assertThat(cut.path("rate").asInt()).isEqualTo(policy.equals("balanced") ? 576 : 720);
            assertThat(cut.path("reason").asString())
                    .isEqualTo(policy.equals("balanced") ? "ingress_saturated" : "ceiling");
            var hold = step(policy, 2, 0, 0, 0, 0, 0, 0);
            assertThat(hold.path("ingressSaturatedLast").asInt()).isEqualTo(72);
            assertThat(hold.path("reason").asString())
                    .isEqualTo(policy.equals("balanced") ? "ingress_hold" : "ceiling");
            assertThat(hold.path("rate").asInt()).isEqualTo(cut.path("rate").asInt());
            var clear = step(policy, 3, 0, 0, 0, 0, 0, 0);
            assertThat(clear.path("ingressSaturatedLast").asInt()).isZero();
            assertThat(clear.path("rate").asInt()).isEqualTo(policy.equals("balanced") ? 648 : 720);
        }
    }

    @Test
    void simultaneousConnectionWaitCannotHideSevereIngressOrCompoundTheCut() {
        step("balanced", 0, 0, 0, 4, 0, 0, 0, 614);
        var cut = step("balanced", 1, 0, 0, 0, 0, 0, 0, 614);
        assertThat(cut.path("reason").asString()).isEqualTo("ingress_overload");
        assertThat(cut.path("rate").asInt()).isEqualTo(360);
        assertThat(step("balanced", 2, 0, 0, 0, 0, 0, 0).path("rate").asInt()).isEqualTo(360);
        assertThat(step("balanced", 3, 0, 0, 0, 0, 0, 0).path("rate").asInt()).isEqualTo(432);
    }

    @Test
    void ingressFloorDoesNotOverrideStrongerCapacityProtections() {
        for (int sec = 0; sec <= 3; sec++) {
            step("balanced", sec, 0, 0, 0, 0, 0, 0, 100);
        }
        var floor = step("balanced", 4, 0, 0, 0, 0, 0, 0, 100);
        assertThat(floor.path("rate").asInt()).isEqualTo(432);
        var age = step("balanced", 5, 0, 0, 0, 0, 1, 1000, 100);
        assertThat(age.path("reason").asString()).isEqualTo("severe_age");
        assertThat(age.path("rate").asInt()).isEqualTo(216);
        var low = step("balanced", 6, 0, 0, 1, 0, 0, 0, 100);
        assertThat(low.path("rate").asInt()).isEqualTo(216);
        var waiting = step("balanced", 7, 0, 0, 1, 0, 0, 0, 100);
        assertThat(waiting.path("reason").asString()).isEqualTo("wait_hold");
        var sustained = step("balanced", 8, 0, 1, 0, 0, 0, 0, 100);
        assertThat(sustained.path("reason").asString()).isEqualTo("sustained_wait");
        assertThat(sustained.path("rate").asInt()).isEqualTo(172);
        var store = step("balanced", 9, 0, 0, 0, 0, 0, 0, 100);
        assertThat(store.path("reason").asString()).isEqualTo("store_error");
        assertThat(store.path("rate").asInt()).isEqualTo(86);
    }

    @Test
    void oldControllerReusesOneWaitThreeTimesAndBalancedHoldsOnlyTheFirstSecond() {
        for (String policy : List.of("legacy", "balanced")) {
            clearTestBuckets();
            step(policy, 0, 0, 0, 1, 0, 0, 0);
            var first = step(policy, 1, 0, 0, 0, 0, 0, 0);
            assertThat(first.path("atMs").asLong()).isEqualTo(1_700_000_001_125L);
            assertThat(first.path("policy").asString()).isEqualTo(policy);
            assertThat(first.path("reason").asString())
                    .isEqualTo(policy.equals("legacy") ? "waiting" : "wait_hold");
            step(policy, 2, 0, 0, 0, 0, 0, 0);
            var third = step(policy, 3, 0, 0, 0, 0, 0, 0);
            assertThat(third.path("rate").asInt()).isEqualTo(policy.equals("legacy") ? 90 : 720);
        }
    }

    @Test
    void oneFastWaiterWithProgressDoesNotCompoundButAgeOrSlowAcquisitionStillCuts() {
        step("balanced", 0, 150, 0, 1, 2499, 0, 0);
        for (int second = 1; second <= 4; second++) {
            var healthy = step("balanced", second, 150, 0, 1, 800, 12, 80);
            assertThat(healthy.path("isolatedWait").asBoolean()).isTrue();
            assertThat(healthy.path("waitStreak").asInt()).isZero();
            assertThat(healthy.path("rate").asInt()).isEqualTo(720);
        }
        var aged = step("balanced", 5, 150, 0, 1, 2500, 12, 250);
        assertThat(aged.path("reason").asString()).isEqualTo("wait_hold");
        var cut = step("balanced", 6, 150, 0, 1, 800, 12, 80);
        assertThat(cut.path("reason").asString()).isEqualTo("sustained_wait");
        assertThat(cut.path("rate").asInt()).isEqualTo(576);
        assertThat(step("balanced", 7, 150, 0, 0, 0, 12, 80).path("rate").asInt()).isEqualTo(612);
    }

    @Test
    void fastPeersCannotMaskOneSlowOrStalledPoolAndOldSlotDoesNotPoisonRecovery() {
        for (int second = 0; second < 2; second++) {
            redis.execute(
                    feedbackScript,
                    List.of(
                            SqlCapacityFeedback.SAMPLES,
                            SqlAdmissionBudget.RATE,
                            SqlCapacityFeedback.HISTORY),
                    "0",
                    "0",
                    "1",
                    second == 0 ? "1" : "0",
                    second == 0 ? "10000" : "0",
                    "-1",
                    "-1",
                    "720",
                    "balanced",
                    "0",
                    Integer.toString(1_700_000_000 + second));
            for (int i = 0; i < 5; i++) step("balanced", second, 30, 0, 0, 100, 10, 75);
        }
        var cut = step("balanced", 2, 100, 0, 1, 800, 10, 75);
        assertThat(cut.path("reason").asString()).isEqualTo("sustained_wait");
        assertThat(cut.path("meanBorrowUsLast").asInt()).isLessThan(2500);
        for (int second = 3; second <= 6; second++) {
            assertThat(
                            step("balanced", second, 100, 0, 1, 800, 10, 75)
                                    .path("isolatedWait")
                                    .asBoolean())
                    .isTrue();
        }
    }

    @Test
    void sustainedConnectionPressureCutsOncePerPairAndMissingSamplesBreakTheStreak() {
        step("balanced", 0, 0, 0, 2, 0, 0, 0);
        assertThat(step("balanced", 1, 0, 0, 0, 10000, 0, 0).path("rate").asInt()).isEqualTo(720);
        var cut = step("balanced", 2, 0, 0, 1, 0, 0, 0);
        assertThat(cut.path("rate").asInt()).isEqualTo(576);
        assertThat(cut.path("meanBorrowUsLast").asInt()).isEqualTo(10000);
        assertThat(cut.path("reason").asString()).isEqualTo("sustained_wait");
        assertThat(step("balanced", 3, 0, 0, 1, 0, 0, 0).path("rate").asInt()).isEqualTo(576);
        assertThat(step("balanced", 4, 0, 0, 1, 0, 0, 0).path("rate").asInt()).isEqualTo(460);
        step("balanced", 6, 0, 0, 1, 0, 0, 0);
        assertThat(step("balanced", 7, 0, 0, 0, 0, 0, 0).path("waitStreak").asInt()).isOne();
    }

    @Test
    void freshStoreErrorsAndSevereAgeAlwaysActBeforeWindowFillsWithoutReplayingOldErrors() {
        step("balanced", 0, 0, 1, 0, 0, 0, 0);
        var cut = step("balanced", 1, 0, 0, 0, 0, 0, 0);
        assertThat(cut.path("rate").asInt()).isEqualTo(360);
        assertThat(cut.path("reason").asString()).isEqualTo("store_error");
        var hold = step("balanced", 2, 0, 1, 0, 0, 0, 0);
        assertThat(hold.path("newErrors").asInt()).isZero();
        assertThat(hold.path("errors3s").asInt()).isOne();
        assertThat(hold.path("rate").asInt()).isEqualTo(360);
        assertThat(step("balanced", 3, 0, 0, 0, 0, 0, 0).path("rate").asInt()).isEqualTo(180);
        var severe = step("balanced", 4, 0, 0, 0, 0, 1, 1000);
        assertThat(severe.path("reason").asString()).isEqualTo("severe_age");
        assertThat(severe.path("rate").asInt()).isEqualTo(90);
    }

    @Test
    void openingNeedsThreeActiveSecondsAndWorkerCanOnlyReportFallbackOnce() {
        step("balanced", 0, 0, 0, 0, 0, 0, 0);
        step("balanced", 1, 0, 0, 0, 0, 0, 0);
        step("balanced", 2, 100, 0, 0, 0, 0, 0);
        var growing = step("balanced", 3, 100, 0, 0, 0, 100, 300);
        assertThat(growing.path("activeSeconds").asInt()).isOne();
        assertThat(growing.path("fullSeconds").asInt()).isEqualTo(3);
        assertThat(growing.path("rate").asInt()).isEqualTo(720);
        step("balanced", 4, 100, 0, 0, 0, 100, 300);
        var full = step("balanced", 5, 0, 0, 0, 0, 100, 300);
        assertThat(full.path("reason").asString()).isEqualTo("backlog");
        assertThat(full.path("rate").asInt()).isEqualTo(360);
        redis.delete(SqlAdmissionBudget.RATE);
        var stale = step("balanced", 9, 0, 0, 0, 0, -1, -1);
        assertThat(stale.path("reason").asString()).isEqualTo("stale_feedback");
        assertThat(stale.path("rate").asInt()).isEqualTo(180);
        step("balanced", 10, 0, 0, 0, 0, -1, -1);
        assertThat(redis.hasKey(SqlAdmissionBudget.RATE)).isFalse();
        assertThat(redis.opsForList().size(SqlCapacityFeedback.HISTORY)).isEqualTo(7);
        assertThat(step("balanced", 11, 0, 0, 0, 0, 0, 0).path("rate").asInt()).isEqualTo(252);
    }

    @Test
    void joinedCheckPreservesSnapshotAndNeverChargesSqlAfterEitherEarlierRejection()
            throws Exception {
        var metrics = new SimpleMeterRegistry();
        var limits =
                new RateLimitProperties(
                        true, 1, 5, 5, Duration.ofMinutes(1), Duration.ofMinutes(1), 1, 4);
        var sql =
                new SqlAdmissionBudget(
                        redis, new SqlAdmissionProperties(Mode.ENFORCE, 1, 4), metrics);
        var admission =
                new ClaimAdmissionService(
                        limits, new RedisRateLimiter(redis, metrics), metrics, sql);
        String detail = "vf:test:detail:1", bucket = "vf:limit:claim:{1}:bucket";
        String global = SqlAdmissionBudget.PREFIX + "enforce:global";
        redis.opsForValue().set(detail, "active", Duration.ofMinutes(1));
        assertThat(admission.checkSql(11, 1, detail)).isEqualTo("active");
        var initial = redis.opsForHash().entries(global);
        assertThatThrownBy(() -> admission.checkSql(11, 1, detail))
                .isInstanceOfSatisfying(
                        AdmissionException.class,
                        e -> assertThat(e.scope()).isEqualTo("claim_user"));
        long future = System.currentTimeMillis() + 30000;
        redis.opsForHash()
                .putAll(
                        bucket,
                        java.util.Map.of("balance", "0", "updated", Long.toString(future * 1000)));
        assertThatThrownBy(() -> admission.checkSql(12, 1, detail))
                .isInstanceOfSatisfying(
                        AdmissionException.class,
                        e -> assertThat(e.scope()).isEqualTo("claim_campaign"));
        assertThat(redis.opsForHash().entries(global)).isEqualTo(initial);
        assertThat(metrics.get("vf.claim.sql.admission").tag("reason", "share").counter().count())
                .isOne();

        redis.delete(List.of(detail, bucket));
        assertThat(admission.checkSql(13, 1, detail)).isNull();
        redis.opsForHash()
                .putAll(global, java.util.Map.of("tokens", "0", "time", Long.toString(future)));
        assertThatThrownBy(() -> admission.checkSql(14, 1, detail))
                .isInstanceOfSatisfying(
                        AdmissionException.class,
                        e -> assertThat(e.scope()).isEqualTo("sql_global"));
        assertThat(redis.opsForValue().get("vf:limit:claim:{1}:user:14")).isEqualTo("1");
    }

    @Test
    void depletionPreservesTheQuietCampaignShareAndOnlyObserveReturnsTheDetail() throws Exception {
        var metrics = new SimpleMeterRegistry();
        var limits =
                new RateLimitProperties(
                        true, 1, 5, 5, Duration.ofMinutes(1), Duration.ofMinutes(1), 5, 5);
        String detail = "vf:test:detail:3";
        redis.opsForValue().set(detail, "active", Duration.ofMinutes(1));
        redis.opsForValue().set(SqlAdmissionBudget.RATE, "720");
        long future = System.currentTimeMillis() + 30000;
        for (var mode : List.of(Mode.ENFORCE, Mode.OBSERVE)) {
            String prefix =
                    SqlAdmissionBudget.PREFIX + (mode == Mode.ENFORCE ? "enforce:" : "observe:");
            String global = prefix + "global", quiet = prefix + "campaign:3";
            var budget =
                    new SqlAdmissionBudget(
                            redis, new SqlAdmissionProperties(mode, 720, 144), metrics);
            redis.opsForZSet().add(prefix + "active", "1", future);
            redis.opsForZSet().add(prefix + "active", "2", future);
            redis.opsForHash()
                    .putAll(global, java.util.Map.of("tokens", "0", "time", Long.toString(future)));
            redis.opsForHash()
                    .putAll(quiet, java.util.Map.of("tokens", "8", "time", Long.toString(future)));
            var admission =
                    new ClaimAdmissionService(
                            limits, new RedisRateLimiter(redis, metrics), metrics, budget);
            if (mode == Mode.ENFORCE) {
                assertThatThrownBy(() -> admission.checkSql(31, 3, detail))
                        .isInstanceOfSatisfying(
                                AdmissionException.class,
                                e -> assertThat(e.scope()).isEqualTo("sql_global"));
            } else {
                assertThat(admission.checkSql(32, 3, detail)).isEqualTo("active");
            }
            assertThat(redis.opsForHash().get(quiet, "tokens")).isEqualTo("8");
            assertThat(redis.opsForZSet().size(prefix + "active")).isEqualTo(3);
            redis.opsForHash().put(global, "tokens", "1");
            assertThat(admission.checkSql(mode == Mode.ENFORCE ? 33 : 34, 3, detail))
                    .isEqualTo("active");
            assertThat(redis.opsForHash().get(global, "tokens")).isEqualTo("0");
            assertThat(redis.opsForHash().get(quiet, "tokens")).isEqualTo("7");
        }
    }

    @Test
    void joinedSqlFailurePreservesObserveAndEnforceWithoutRepeatingUserQuota() throws Exception {
        var limits =
                new RateLimitProperties(
                        true, 5, 5, 5, Duration.ofMinutes(1), Duration.ofMinutes(1), 5, 5);
        var metrics = new SimpleMeterRegistry();
        var limiter = new RedisRateLimiter(redis, metrics);
        String detail = "vf:test:detail:2";
        redis.opsForValue().set(detail, "active", Duration.ofMinutes(1));
        // Wrong type only affects GET of the SQL rate. The original user check still succeeds.
        redis.opsForList().leftPush(SqlAdmissionBudget.RATE, "wrong-type");
        var observed =
                new SqlAdmissionBudget(
                        redis, new SqlAdmissionProperties(Mode.OBSERVE, 10, 4), metrics);
        var enforced =
                new SqlAdmissionBudget(
                        redis, new SqlAdmissionProperties(Mode.ENFORCE, 10, 4), metrics);
        assertThat(
                        new ClaimAdmissionService(limits, limiter, metrics, observed)
                                .checkSql(20, 2, detail))
                .isEqualTo("active");
        assertThatThrownBy(
                        () ->
                                new ClaimAdmissionService(limits, limiter, metrics, enforced)
                                        .checkSql(20, 2, detail))
                .isInstanceOfSatisfying(
                        AdmissionException.class,
                        e -> assertThat(e.scope()).isEqualTo("sql_unavailable"));
        assertThat(redis.opsForValue().get("vf:limit:claim:{2}:user:20")).isEqualTo("2");
    }

    @Test
    void twoEntrancesShareOneBurstAndObserveNeverDebitsEnforcement() throws Exception {
        var observed = new SimpleMeterRegistry();
        var shadow =
                new SqlAdmissionBudget(
                        redis, new SqlAdmissionProperties(Mode.OBSERVE, 1, 4), observed);
        for (int i = 0; i < 10; i++) shadow.check(1);
        assertThat(
                        observed.get("vf.claim.sql.admission")
                                .tags("outcome", "would_reject", "reason", "global")
                                .counter()
                                .count())
                .isPositive();
        var limits = new SqlAdmissionProperties(Mode.ENFORCE, 1, 4);
        var first = new SqlAdmissionBudget(redis, limits, new SimpleMeterRegistry());
        var second = new SqlAdmissionBudget(redis, limits, new SimpleMeterRegistry());
        var accepted = new AtomicInteger();
        var start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(8)) {
            var tasks =
                    java.util.stream.IntStream.range(0, 32)
                            .mapToObj(
                                    i ->
                                            pool.submit(
                                                    () -> {
                                                        start.await();
                                                        try {
                                                            (i % 2 == 0 ? first : second).check(1);
                                                            accepted.incrementAndGet();
                                                        } catch (AdmissionException denied) {
                                                            assertThat(denied.status())
                                                                    .isEqualTo(429);
                                                            assertThat(denied.scope())
                                                                    .isEqualTo("sql_global");
                                                        }
                                                        return null;
                                                    }))
                            .toList();
            long begin = System.nanoTime();
            start.countDown();
            for (var task : tasks) task.get(5, TimeUnit.SECONDS);
            assertThat(accepted.get())
                    .isBetween(
                            4, 4 + (int) Duration.ofNanos(System.nanoTime() - begin).toSeconds());
        }
    }

    @Test
    void hotActivityBorrowsButLeavesRoomForTwoOtherActiveActivities() throws Exception {
        var metrics = new SimpleMeterRegistry();
        var limit =
                new SqlAdmissionBudget(
                        redis, new SqlAdmissionProperties(Mode.ENFORCE, 1, 12), metrics);
        for (long id = 1; id <= 3; id++) limit.check(id);
        for (int i = 0; i < 6; i++) limit.check(1);
        assertThat(metrics.get("vf.claim.sql.admission").tag("reason", "borrow").counter().count())
                .isPositive();
        assertThatThrownBy(() -> limit.check(1))
                .isInstanceOfSatisfying(
                        AdmissionException.class,
                        ex -> assertThat(ex.scope()).isEqualTo("sql_campaign"));
        limit.check(2);
        limit.check(3);
    }

    @Test
    void missingSamplerUsesQuarterCapacityAndWorkerCannotRenewIt() throws Exception {
        var config = new SqlAdmissionProperties(Mode.ENFORCE, 4, 8);
        var worker =
                new SqlCapacityFeedback(
                        redis,
                        config,
                        new StaticListableBeanFactory().getBeanProvider(ClaimQueueMetrics.class),
                        new SimpleMeterRegistry());
        worker.sample();
        assertThat(redis.hasKey(SqlAdmissionBudget.RATE)).isFalse();
        var budget = new SqlAdmissionBudget(redis, config, new SimpleMeterRegistry());
        budget.check(1);
        budget.check(1);
        assertThatThrownBy(() -> budget.check(1)).isInstanceOf(AdmissionException.class);
    }

    @Test
    void agedPendingReducesRateAndCommittedSqlDecisionAllowsGradualRecovery() throws Exception {
        long campaign = publish();
        var config = new SqlAdmissionProperties(Mode.ENFORCE, 720, 144);
        var registry = new SimpleMeterRegistry();
        var feedback = new SqlCapacityFeedback(redis, config, collector, registry);
        var worker =
                new SqlCapacityFeedback(
                        redis,
                        config,
                        new StaticListableBeanFactory().getBeanProvider(ClaimQueueMetrics.class),
                        app);
        feedback.sample();
        assertThat(gauge(registry, "recommended.rate")).isEqualTo(720);
        long user =
                jdbc.queryForObject("SELECT id FROM users WHERE username='user-demo'", Long.class);
        var id = inbox.submit(campaign, user);
        jdbc.update(
                "UPDATE claim_inbox SET accepted_at=UTC_TIMESTAMP(3) - INTERVAL 5 SECOND WHERE claim_id=?",
                id.toString());
        Thread.sleep(1100);
        feedback.sample();
        assertThat(gauge(registry, "pending")).isOne();
        assertThat(gauge(registry, "oldest.millis")).isGreaterThanOrEqualTo(5000);
        double reduced = gauge(registry, "recommended.rate");
        assertThat(reduced).isLessThan(720);
        assertThat(processor.process(campaign, 32)).isOne();
        worker.sample();
        Thread.sleep(1100);
        feedback.sample();
        assertThat(gauge(registry, "pending")).isZero();
        assertThat(gauge(registry, "commit.rate")).isEqualTo(1d / 3);
        assertThat(gauge(registry, "recommended.rate")).isGreaterThan(reduced).isLessThan(720);
    }

    @Test
    void aggregateIncludesOtherPeersConnectionWaitAndStoreFailuresButNotBrokerCommits()
            throws Exception {
        var config = new SqlAdmissionProperties(Mode.OBSERVE, 720, 144);
        var registry = new SimpleMeterRegistry();
        var feedback = new SqlCapacityFeedback(redis, config, collector, registry);
        var peer = new SimpleMeterRegistry();
        var api =
                new SqlCapacityFeedback(
                        redis,
                        config,
                        new StaticListableBeanFactory().getBeanProvider(ClaimQueueMetrics.class),
                        peer);
        feedback.sample();
        peer.counter("vf.store.capacity.errors").increment();
        peer.counter("vf.claim.channel.committed", "dispatch", "BROKER").increment(900);
        peer.gauge("hikaricp.connections.pending", new AtomicInteger(2));
        peer.timer("hikaricp.connections.acquire").record(Duration.ofMillis(15));
        api.sample();
        Thread.sleep(1100);
        feedback.sample();
        assertThat(gauge(registry, "store.errors")).isOne();
        assertThat(gauge(registry, "connection.waiters")).isEqualTo(2);
        assertThat(gauge(registry, "connection.millis")).isEqualTo(15);
        assertThat(gauge(registry, "commit.rate")).isZero();
        assertThat(gauge(registry, "recommended.rate")).isLessThan(720);
    }

    private double gauge(SimpleMeterRegistry metrics, String name) {
        return metrics.get("vf.claim.sql.feedback." + name).gauge().value();
    }

    private long publish() throws Exception {
        var admin = new SessionApi("http://127.0.0.1:" + port, "admin-demo", password);
        var now = Instant.now();
        var draft =
                json.createObjectNode()
                        .put("name", "SQL admission")
                        .put("totalStock", 4)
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
}
