package com.example.voucherflow.protection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import com.example.voucherflow.campaign.cache.CacheProperties;
import com.example.voucherflow.campaign.cache.CampaignCacheEntry;
import com.example.voucherflow.campaign.cache.CampaignDetailCache;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.queue.ClaimQueueBudget;
import com.example.voucherflow.queue.ClaimCapacityFeedback;
import com.example.voucherflow.queue.ClaimFeedbackProperties;
import com.example.voucherflow.queue.ClaimQueueProperties;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.databind.json.JsonMapper;

/** 使用真实 Redis 验证原子限流、有效期及缓存和准入的不同故障处理策略。 */
@Testcontainers
class RedisProtectionIT {
        @Container
        static final GenericContainer<?> redisContainer = new GenericContainer<>("redis:7.4.2-alpine")
                        .withExposedPorts(6379);

        static LettuceConnectionFactory connection;
        static StringRedisTemplate redis;

        @BeforeAll
        static void connect() {
                connection = connection(redisContainer.getHost(), redisContainer.getMappedPort(6379));
                redis = new StringRedisTemplate(connection);
        }

        @AfterAll
        static void close() {
                connection.destroy();
        }

        @Test
        void concurrentAdmissionIsAtomicAndHasExpiry() throws Exception {
                var limiter = new RedisRateLimiter(redis, new SimpleMeterRegistry());
                String key = "vf:test:limit:" + UUID.randomUUID();
                var start = new CountDownLatch(1);
                var allowed = new AtomicInteger();
                var rejected = new AtomicInteger();
                try (var pool = Executors.newFixedThreadPool(8)) {
                        var futures = java.util.stream.IntStream.range(0, 24)
                                        .mapToObj(
                                                        i -> pool.submit(
                                                                        () -> {
                                                                                start.await();
                                                                                try {
                                                                                        limiter.acquire(
                                                                                                        key,
                                                                                                        4,
                                                                                                        Duration.ofSeconds(
                                                                                                                        30),
                                                                                                        "test");
                                                                                        allowed.incrementAndGet();
                                                                                } catch (AdmissionException ex) {
                                                                                        assertThat(ex.status())
                                                                                                        .isEqualTo(429);
                                                                                        assertThat(ex.retryAfterSeconds())
                                                                                                        .isBetween(1L, 30L);
                                                                                        rejected.incrementAndGet();
                                                                                }
                                                                                return null;
                                                                        }))
                                        .toList();
                        start.countDown();
                        for (var future : futures) {
                                future.get(5, TimeUnit.SECONDS);
                        }
                        assertThat(allowed).hasValue(4);
                        assertThat(rejected).hasValue(20);
                        assertThat(redis.getExpire(key, TimeUnit.MILLISECONDS)).isBetween(1L, 30000L);
                } finally {
                        redis.delete(key);
                }
        }

        @Test
        void oneAccountCannotUseUpTheStoreAndDistinctAccountsStillShareAnAtomicCeiling() throws Exception {
                var limiter = new RedisRateLimiter(redis, new SimpleMeterRegistry());
                var limits = new RateLimitProperties(true, 2, 5, 8, Duration.ofSeconds(1),
                                Duration.ofMinutes(1), 5, 5, 3);
                String address = UUID.randomUUID().toString();
                String source = "vf:limit:login:" + address;
                var start = new CountDownLatch(1);
                try (var pool = Executors.newFixedThreadPool(8)) {
                        var attempts = java.util.stream.IntStream.range(0, 24).mapToObj(i -> pool.submit(() -> {
                                start.await();
                                try {
                                        limiter.acquireLogin(address, "cashier", limits);
                                        return 1;
                                } catch (AdmissionException ex) {
                                        assertThat(ex.status()).isEqualTo(429);
                                        assertThat(ex.scope()).isEqualTo("login_account");
                                        return 0;
                                }
                        })).toList();
                        start.countDown();
                        int accepted = 0;
                        for (var attempt : attempts) accepted += attempt.get(10, TimeUnit.SECONDS);
                        assertThat(accepted).isEqualTo(3);
                }
                assertThat(redis.opsForValue().get(source)).isEqualTo("3");
                for (int i = 0; i < 5; i++) limiter.acquireLogin(address, "other-" + i, limits);
                assertThatThrownBy(() -> limiter.acquireLogin(address, "next", limits))
                                .isInstanceOfSatisfying(AdmissionException.class, ex -> {
                                        assertThat(ex.status()).isEqualTo(429);
                                        assertThat(ex.scope()).isEqualTo("login");
                                });
                assertThat(redis.opsForValue().get(source)).isEqualTo("8");
                assertThat(redis.keys("vf:limit:login:{" + source + "}:*")).hasSize(6)
                                .allSatisfy(key -> {
                                        assertThat(key).doesNotContain("cashier", "other-", "next");
                                        assertThat(redis.getExpire(key, TimeUnit.MILLISECONDS)).isBetween(1L, 60000L);
                                });
                limiter.acquireLogin(address + "-other", "cashier", limits);
        }

        @Test
        void loginUsesTheLaterExpiryAndRepairsMissingTtlWithoutExtendingActiveCounters() {
                var limiter = new RedisRateLimiter(redis, new SimpleMeterRegistry());
                var limits = new RateLimitProperties(true, 2, 5, 1, Duration.ofSeconds(1),
                                Duration.ofSeconds(30), 5, 5, 1);
                String address = UUID.randomUUID().toString();
                String source = "vf:limit:login:" + address;
                limiter.acquireLogin(address, "agent", limits);
                String account = redis.keys("vf:limit:login:{" + source + "}:*").iterator().next();
                redis.persist(account);
                redis.expire(source, Duration.ofSeconds(5));
                assertThatThrownBy(() -> limiter.acquireLogin(address, "agent", limits))
                                .isInstanceOfSatisfying(AdmissionException.class,
                                                ex -> assertThat(ex.retryAfterSeconds()).isEqualTo(30));
                assertThat(redis.getExpire(source, TimeUnit.MILLISECONDS)).isBetween(1L, 5000L);
                assertThat(redis.getExpire(account, TimeUnit.MILLISECONDS)).isBetween(1L, 30000L);
                redis.expire(source, Duration.ofMillis(100));
                redis.expire(account, Duration.ofMillis(100));
                await().atMost(Duration.ofSeconds(5)).until(() -> !redis.hasKey(source) && !redis.hasKey(account));
                limiter.acquireLogin(address, "agent", limits);
                assertThat(redis.opsForValue().get(source)).isEqualTo("1");
                assertThat(redis.opsForValue().get(account)).isEqualTo("1");
        }

        @Test
        void lateBrokerReceiptCannotConfirmANewerReservation() {
                var config = new ClaimQueueProperties(
                                false,
                                false,
                                "",
                                false,
                                "",
                                "",
                                "",
                                1,
                                1,
                                1,
                                Duration.ofSeconds(1),
                                Duration.ofSeconds(1));
                var budget = new ClaimQueueBudget(redis, config, new SimpleMeterRegistry());
                UUID id = UUID.randomUUID();
                String first = budget.reserve(1, id).orElseThrow();
                budget.completed(1, id);

                String retry = budget.reserve(1, id).orElseThrow();
                assertThat(retry).isNotEqualTo(first);
                budget.confirmed(1, id, first);
                assertThat(budget.reserve(1, id)).contains(retry);

                // 重试在发送前退出，本次预约占用的名额应在短期租约到期后释放。
                UUID next = UUID.randomUUID();
                assertThatThrownBy(() -> budget.reserve(1, next))
                                .isInstanceOfSatisfying(
                                                AdmissionException.class, ex -> assertThat(ex.status()).isEqualTo(429));
                await().atMost(Duration.ofSeconds(8))
                                .ignoreException(AdmissionException.class)
                                .untilAsserted(() -> assertThat(budget.reserve(1, next)).isPresent());
                budget.confirmed(1, next, budget.reserve(1, next).orElseThrow());
                assertThat(budget.reserve(1, next)).isEmpty();
                budget.completed(1, next);
        }

        @Test
        void batchCompletionReleasesOnlyItsOwnClaimsAndKeepsRetryReceipts() {
                var settings = new ClaimQueueProperties(false, false, "", false, "", "", "", 1, 1, 80,
                                Duration.ofSeconds(40), Duration.ofSeconds(3));
                var budget = new ClaimQueueBudget(redis, settings, new SimpleMeterRegistry());
                long campaign = 717;
                var confirmed = UUID.randomUUID();
                var sending = UUID.randomUUID();
                var another = UUID.randomUUID();
                var batch = java.util.List.of(confirmed, sending);
                try {
                        budget.confirmed(campaign, confirmed, budget.reserveForSubmit(campaign, confirmed).orElseThrow());
                        String lateToken = budget.reserveForSubmit(campaign, sending).orElseThrow();
                        budget.confirmed(campaign, another, budget.reserveForSubmit(campaign, another).orElseThrow());
                        budget.completedBatch(campaign, batch);
                        budget.completedBatch(campaign, batch);
                        assertThat(budget.confirmed(campaign, sending, lateToken, true)).isNegative();
                        for (var member : batch) {
                                assertThat(budget.reserveForSubmit(campaign, member)).isEmpty();
                                for (String index : java.util.List.of("sending", "accepted",
                                                "campaign:717:sending", "campaign:717:accepted")) {
                                        assertThat(redis.opsForZSet().score("vf:{claim-queue}:" + index, member.toString())).isNull();
                                }
                        }
                        assertThat(redis.opsForZSet().score("vf:{claim-queue}:accepted", another.toString())).isNotNull();
                } finally {
                        budget.completedBatch(campaign, java.util.List.of(confirmed, sending, another));
                }
        }

        @Test
        void confirmationReturnsRankOnlyWhenItAddsTheClaimToTheGlobalQueue() {
                var config = new ClaimQueueProperties(false, false, "", false, "", "", "", 1, 1, 80,
                                Duration.ofSeconds(40), Duration.ofSeconds(3));
                var budget = new ClaimQueueBudget(redis, config, new SimpleMeterRegistry());
                var ahead = UUID.randomUUID();
                var first = UUID.randomUUID();
                var other = UUID.randomUUID();
                String accepted = "vf:{claim-queue}:accepted";
                try {
                        redis.opsForZSet().add(accepted, ahead.toString(), 1);
                        String token = budget.reserve(715, first).orElseThrow();
                        assertThat(budget.confirmed(715, first, "stale", true)).isNegative();
                        assertThat(budget.confirmed(715, first, token, true)).isEqualTo(1);
                        assertThat(budget.confirmed(715, first, token, true)).isNegative();
                        String otherToken = budget.reserve(716, other).orElseThrow();
                        assertThat(budget.confirmed(716, other, otherToken, false)).isNegative();
                        assertThat(budget.reserve(716, other)).isEmpty();
                        budget.completed(715, first);
                        token = budget.reserve(715, first).orElseThrow();
                        budget.completed(715, first);
                        assertThat(budget.confirmed(715, first, token, true)).isNegative();
                } finally {
                        budget.completed(715, first);
                        budget.completed(716, other);
                        redis.opsForZSet().remove(accepted, ahead.toString());
                }
        }

        @Test
        void feedbackReservesAnotherCampaignShareAndReplaysAnAcceptedClaimAtCapacity() {
                var limits = new ClaimFeedbackProperties(ClaimFeedbackProperties.Mode.ENFORCE, java.util.Set.of(811L, 812L), 4);
                var config = new ClaimQueueProperties(false, false, "", false, "", "", "", 1, 1, 80,
                                Duration.ofSeconds(40), Duration.ofSeconds(3));
                var budget = new ClaimQueueBudget(redis, config, new SimpleMeterRegistry(), limits);
                var ids = java.util.stream.IntStream.range(0, 6).mapToObj(i -> UUID.randomUUID()).toList();
                try {
                        // Both per-second quotas must be exercised in the same Redis second.
                        await().atMost(Duration.ofSeconds(2)).until(() ->
                                redis.execute(new org.springframework.data.redis.core.script.DefaultRedisScript<>(
                                        "return tonumber(redis.call('TIME')[2])", Long.class), java.util.List.of()) < 250000);
                        for (int i = 0; i < 3; i++) {
                                var token = budget.reserveForSubmit(811, ids.get(i)).orElseThrow();
                                budget.confirmed(811, ids.get(i), token);
                        }
                        assertThatThrownBy(() -> budget.reserveForSubmit(811, ids.get(3))).isInstanceOf(AdmissionException.class);
                        assertThat(budget.reserveForSubmit(812, ids.get(4))).isPresent();
                        assertThatThrownBy(() -> budget.reserveForSubmit(812, ids.get(5))).isInstanceOf(AdmissionException.class);
                        assertThat(budget.reserveForSubmit(811, ids.getFirst())).isEmpty();
                        budget.completed(811, ids.getFirst());
                        assertThat(budget.reserveForSubmit(811, ids.getFirst())).isEmpty();
                } finally {
                        for (int i = 0; i < ids.size(); i++) budget.completed(i < 4 ? 811 : 812, ids.get(i));
                }
        }

        @Test
        void feedbackObservesBacklogAndRecoversGraduallyAfterDrain() {
                var limits = new ClaimFeedbackProperties(ClaimFeedbackProperties.Mode.OBSERVE, java.util.Set.of(), 80);
                var queue = new ClaimQueueProperties(false, false, "", false, "", "", "", 1, 1, 80,
                                Duration.ofSeconds(40), Duration.ofSeconds(3));
                var metrics = new SimpleMeterRegistry();
                var feedback = new ClaimCapacityFeedback(redis, limits, queue, metrics);
                var pending = UUID.randomUUID().toString();
                var key = "vf:{claim-queue}:accepted";
                try {
                        redis.opsForZSet().add(key, pending, System.currentTimeMillis() - 6000);
                        await().pollInterval(Duration.ofMillis(150)).atMost(Duration.ofSeconds(5)).until(() -> {
                                feedback.sample();
                                return metrics.get("vf.claim.feedback.recommended.rate").gauge().value() < 80;
                        });
                        double reduced = metrics.get("vf.claim.feedback.recommended.rate").gauge().value();
                        redis.opsForZSet().remove(key, pending);
                        await().pollInterval(Duration.ofMillis(150)).atMost(Duration.ofSeconds(3)).until(() -> {
                                feedback.sample();
                                return metrics.get("vf.claim.feedback.recommended.rate").gauge().value() > reduced;
                        });
                        assertThat(metrics.get("vf.claim.feedback.recommended.rate").gauge().value()).isLessThan(80);
                } finally {
                        redis.opsForZSet().remove(key, pending);
                        redis.delete(java.util.List.of("vf:{claim-queue}:feedback:samples", "vf:{claim-queue}:feedback:rate"));
                }
        }

        @Test
        void campaignsCanBorrowIdleCapacityAndLeaveRoomForOtherCampaigns() {
                // 四个名额中，一个活动可借用第三个，第四个留给其他活动。
                var budget = new ClaimQueueBudget(redis, new ClaimQueueProperties(
                                false, false, "", false, "", "", "", 1, 1, 1,
                                Duration.ofSeconds(4), Duration.ofSeconds(3)), new SimpleMeterRegistry());
                var first = UUID.randomUUID();
                var second = UUID.randomUUID();
                var borrowed = UUID.randomUUID();
                var other = UUID.randomUUID();
                try {
                        budget.confirmed(701, first, budget.reserve(701, first).orElseThrow());
                        assertThat(budget.reserve(701, second)).isPresent();
                        assertThat(budget.reserve(701, borrowed)).isPresent();
                        assertThatThrownBy(() -> budget.reserve(701, UUID.randomUUID()))
                                        .isInstanceOf(AdmissionException.class);
                        budget.confirmed(702, other, budget.reserve(702, other).orElseThrow());
                        assertThatThrownBy(() -> budget.reserve(703, UUID.randomUUID()))
                                        .isInstanceOf(AdmissionException.class);
                        assertThat(budget.reserve(702, other)).isEmpty();
                        budget.completed(701, borrowed);
                        assertThat(budget.reserve(701, second)).isPresent();
                        assertThatThrownBy(() -> budget.reserve(701, UUID.randomUUID()))
                                        .isInstanceOf(AdmissionException.class);
                } finally {
                        budget.completed(701, first);
                        budget.completed(701, second);
                        budget.completed(701, borrowed);
                        budget.completed(702, other);
                }
        }

        @Test
        void legacyAcceptedClaimsRetainTheirAgeAndOnlyBlockTheirOwnCampaignAfterAttribution() {
                var budget = new ClaimQueueBudget(redis, new ClaimQueueProperties(
                                false, false, "", false, "", "", "", 1, 1, 1,
                                Duration.ofSeconds(4), Duration.ofSeconds(3)), new SimpleMeterRegistry());
                var legacy = UUID.randomUUID();
                var other = UUID.randomUUID();
                var fresh = UUID.randomUUID();
                try {
                        redis.opsForZSet().add("vf:{claim-queue}:accepted", legacy.toString(), 1);
                        // 旧版仅保存编号与受理时间。
                        assertThat(budget.reserve(711, legacy)).isEmpty();
                        assertThatThrownBy(() -> budget.reserve(711, fresh)).isInstanceOf(AdmissionException.class);
                        budget.confirmed(712, other, budget.reserve(712, other).orElseThrow());
                        assertThat(redis.opsForZSet().score("vf:{claim-queue}:campaign:711:accepted", legacy.toString()))
                                        .isEqualTo(1.0);
                        budget.completed(711, legacy);
                        budget.completed(711, legacy);
                        assertThat(budget.reserve(711, fresh)).isPresent();
                } finally {
                        budget.completed(711, legacy);
                        budget.completed(711, fresh);
                        budget.completed(712, other);
                }
        }

        @Test
        void ageingCampaignIndexRepairsOldConsumerCompletionsAndChangedConfirmationTimesInPages() {
                var budget = new ClaimQueueBudget(redis, new ClaimQueueProperties(
                                false, false, "", false, "", "", "", 1, 1, 1,
                                Duration.ofSeconds(60), Duration.ofSeconds(3)), new SimpleMeterRegistry());
                String global = "vf:{claim-queue}:accepted";
                String campaign = "vf:{claim-queue}:campaign:713:accepted";
                var retained = UUID.randomUUID();
                var fresh = UUID.randomUUID();
                try {
                        // 模拟旧消费者处理完九个过期申请，仅清理全局名额。
                        for (int i = 0; i < 9; i++) {
                                String id = UUID.randomUUID().toString();
                                redis.opsForZSet().add(global, id, 1);
                                redis.opsForZSet().add(campaign, id, 1);
                                redis.opsForZSet().remove(global, id);
                        }
                        long renewed = System.currentTimeMillis();
                        redis.opsForZSet().add(global, retained.toString(), renewed);
                        redis.opsForZSet().add(campaign, retained.toString(), 2);
                        assertThatThrownBy(() -> budget.reserve(713, fresh)).isInstanceOf(AdmissionException.class);
                        assertThat(redis.opsForZSet().size(campaign)).isEqualTo(2);
                        assertThat(budget.reserve(713, fresh)).isPresent();
                        assertThat(redis.opsForZSet().score(campaign, retained.toString())).isEqualTo((double) renewed);
                } finally {
                        redis.delete(campaign);
                        budget.completed(713, retained);
                        budget.completed(713, fresh);
                }
        }

        @Test
        void campaignAtItsShareAdvancesPastALivePageToCleanOldWorkerCompletions() {
                var budget = new ClaimQueueBudget(redis, new ClaimQueueProperties(
                                false, false, "", false, "", "", "", 1, 1, 1,
                                Duration.ofSeconds(20), Duration.ofSeconds(3)), new SimpleMeterRegistry());
                String global = "vf:{claim-queue}:accepted";
                String campaign = "vf:{claim-queue}:campaign:714:accepted";
                var fresh = UUID.randomUUID();
                var entries = java.util.stream.IntStream.range(0, 17).mapToObj(i -> UUID.randomUUID()).toList();
                try {
                        long now = System.currentTimeMillis();
                        for (int i = 0; i < entries.size(); i++) {
                                String id = entries.get(i).toString();
                                redis.opsForZSet().add(global, id, now + i);
                                if (i < 10) redis.opsForZSet().add(campaign, id, now + i);
                        }
                        // 高水位 15，当前活动有八个真实名额和两个刚被旧消费者处理的名额。
                        redis.opsForZSet().remove(global, entries.get(8).toString(), entries.get(9).toString());
                        assertThatThrownBy(() -> budget.reserve(714, fresh)).isInstanceOf(AdmissionException.class);
                        assertThat(budget.reserve(714, fresh)).isPresent();
                        assertThat(redis.opsForZSet().size(campaign)).isEqualTo(8);
                } finally {
                        for (var entry : entries) budget.completed(714, entry);
                        budget.completed(714, fresh);
                }
        }

        @Test
        void directUserRejectionsPreserveTheFixedWindowCampaignQuota() {
                var limiter = new RedisRateLimiter(redis, new SimpleMeterRegistry());
                var config = new RateLimitProperties(
                                true, 1, 2, 5, Duration.ofSeconds(30), Duration.ofMinutes(1), 1, 1);
                limiter.acquireClaim(10, 42, ClaimMode.DIRECT, config);
                assertThatThrownBy(() -> limiter.acquireClaim(10, 42, ClaimMode.DIRECT, config))
                                .isInstanceOfSatisfying(
                                                AdmissionException.class, ex -> assertThat(ex.status()).isEqualTo(429));
                limiter.acquireClaim(11, 42, ClaimMode.DIRECT, config);
                assertThatThrownBy(() -> limiter.acquireClaim(12, 42, ClaimMode.DIRECT, config))
                                .isInstanceOfSatisfying(
                                                AdmissionException.class, ex -> assertThat(ex.status()).isEqualTo(429));
                limiter.acquireClaim(12, 43, ClaimMode.DIRECT, config);
        }

        @Test
        void queuedUserRejectionsPreserveBurstTokensAndTheCampaignRefills() {
                var limiter = new RedisRateLimiter(redis, new SimpleMeterRegistry());
                var config = new RateLimitProperties(
                                true, 1, 1, 5, Duration.ofSeconds(30), Duration.ofMinutes(1), 1, 2);
                limiter.acquireClaim(20, 44, ClaimMode.QUEUED, config);
                assertThatThrownBy(() -> limiter.acquireClaim(20, 44, ClaimMode.QUEUED, config))
                                .isInstanceOfSatisfying(
                                                AdmissionException.class, ex -> assertThat(ex.status()).isEqualTo(429));
                limiter.acquireClaim(21, 44, ClaimMode.QUEUED, config);
                assertThatThrownBy(() -> limiter.acquireClaim(22, 44, ClaimMode.QUEUED, config))
                                .isInstanceOfSatisfying(
                                                AdmissionException.class,
                                                ex -> {
                                                        assertThat(ex.status()).isEqualTo(429);
                                                        assertThat(ex.retryAfterSeconds()).isEqualTo(1);
                                                });
                limiter.acquireClaim(22, 45, ClaimMode.QUEUED, config);

                var nextUser = new AtomicInteger(23);
                await().atMost(Duration.ofSeconds(5))
                                .ignoreException(AdmissionException.class)
                                .untilAsserted(
                                                () -> limiter.acquireClaim(
                                                                nextUser.getAndIncrement(), 44, ClaimMode.QUEUED,
                                                                config));
        }

        @Test
        void queuedAdmissionReadsCurrentDetailWithoutRechargingWhenCacheIsBadOrMissing() {
                var limiter = new RedisRateLimiter(redis, new SimpleMeterRegistry());
                var config = new RateLimitProperties(true, 5, 10, 5, Duration.ofMinutes(1), Duration.ofMinutes(1), 10, 10);
                String detail = CampaignDetailCache.key(875);
                String user = "vf:limit:claim:{875}:user:67";
                try {
                        redis.opsForValue().set(detail, "active");
                        assertThat(limiter.acquireClaim(67, 875, ClaimMode.QUEUED, config, detail)).isEqualTo("active");
                        assertThat(redis.getExpire(user, TimeUnit.SECONDS)).isBetween(1L, 60L);
                        redis.opsForValue().set(detail, "disabled");
                        assertThat(limiter.acquireClaim(67, 875, ClaimMode.QUEUED, config, detail)).isEqualTo("disabled");
                        redis.delete(detail);
                        assertThat(limiter.acquireClaim(67, 875, ClaimMode.QUEUED, config, detail)).isNull();
                        redis.opsForList().leftPush(detail, "wrong-type");
                        redis.persist(user);
                        assertThat(limiter.acquireClaim(67, 875, ClaimMode.QUEUED, config, detail)).isNull();
                        assertThat(redis.getExpire(user, TimeUnit.SECONDS)).isBetween(1L, 60L);
                        assertThat(redis.opsForValue().get(user)).isEqualTo("4");
                } finally {
                        redis.delete(java.util.List.of(detail, user, "vf:limit:claim:{875}:bucket"));
                }
        }

        @Test
        void counterWithoutExpiryIsRepairedByTheScript() {
                String key = "vf:test:limit:" + UUID.randomUUID();
                redis.opsForValue().set(key, "1");
                try {
                        new RedisRateLimiter(redis, new SimpleMeterRegistry())
                                        .acquire(key, 4, Duration.ofSeconds(30), "test");
                        assertThat(redis.getExpire(key, TimeUnit.MILLISECONDS)).isBetween(1L, 30000L);
                } finally {
                        redis.delete(key);
                }
        }

        @Test
        void missingCacheEntryExpiresAndMalformedCacheFallsBack() {
                var metrics = new SimpleMeterRegistry();
                var cache = cache(redis, metrics);
                String key = CampaignDetailCache.key(7654321);
                try {
                        assertThat(cache.get(7654321)).isEmpty();
                        cache.put(7654321, Optional.empty());
                        assertThat(cache.get(7654321).orElseThrow().kind())
                                        .isEqualTo(CampaignCacheEntry.Kind.MISSING);
                        assertThat(redis.getExpire(key, TimeUnit.MILLISECONDS)).isBetween(1L, 5000L);
                        redis.opsForValue().set(key, "{\"schemaVersion\":100}");
                        assertThat(cache.get(7654321)).isEmpty();
                        assertThat(metrics.counter("voucherflow.cache.requests", "outcome", "error").count())
                                        .isEqualTo(1);
                        cache.evict(7654321);
                        assertThat(redis.hasKey(key)).isFalse();
                } finally {
                        redis.delete(key);
                }
        }

        @Test
        void redisFailureAllowsCacheFallbackButRejectsAdmission() {
                var unavailable = connection("127.0.0.1", 1);
                try {
                        var disconnected = new StringRedisTemplate(unavailable);
                        var cache = cache(disconnected, new SimpleMeterRegistry());
                        assertThat(cache.get(42)).isEmpty();
                        assertThatCode(() -> cache.put(42, Optional.empty())).doesNotThrowAnyException();
                        var limiter = new RedisRateLimiter(disconnected, new SimpleMeterRegistry());
                        var limits = new RateLimitProperties(true, 2, 5, 8, Duration.ofSeconds(1),
                                        Duration.ofMinutes(1), 5, 5, 3);
                        assertThatThrownBy(() -> limiter.acquireLogin("127.0.0.1", "clerk", limits))
                                        .isInstanceOfSatisfying(AdmissionException.class, ex -> {
                                                assertThat(ex.status()).isEqualTo(503);
                                                assertThat(ex.retryAfterSeconds()).isOne();
                                                assertThat(ex.response().code()).isEqualTo("RATE_LIMIT_UNAVAILABLE");
                                        });
                        assertThatThrownBy(
                                        () -> limiter.acquire(
                                                        "vf:test:offline", 1, Duration.ofSeconds(1), "test"))
                                        .isInstanceOfSatisfying(
                                                        AdmissionException.class,
                                                        ex -> {
                                                                assertThat(ex.status()).isEqualTo(503);
                                                                assertThat(ex.response().code())
                                                                                .isEqualTo("RATE_LIMIT_UNAVAILABLE");
                                                        });
                } finally {
                        unavailable.destroy();
                }
        }

        private static CampaignDetailCache cache(
                        StringRedisTemplate template, SimpleMeterRegistry metrics) {
                var config = new CacheProperties(
                                true,
                                Duration.ofSeconds(30),
                                Duration.ofSeconds(10),
                                Duration.ofSeconds(5),
                                true,
                                128,
                                8,
                                Duration.ofMillis(500));
                return new CampaignDetailCache(template, JsonMapper.builder().build(), config, metrics);
        }

        private static LettuceConnectionFactory connection(String host, int port) {
                var client = LettuceClientConfiguration.builder()
                                .commandTimeout(Duration.ofMillis(200))
                                .shutdownTimeout(Duration.ZERO)
                                .build();
                var factory = new LettuceConnectionFactory(new RedisStandaloneConfiguration(host, port), client);
                factory.afterPropertiesSet();
                factory.start();
                return factory;
        }
}
