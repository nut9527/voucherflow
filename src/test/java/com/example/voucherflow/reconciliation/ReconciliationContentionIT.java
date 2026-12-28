package com.example.voucherflow.reconciliation;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

import com.example.voucherflow.campaign.CampaignDtos.DraftRequest;
import com.example.voucherflow.campaign.CampaignService;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.identity.LoginPrincipal;
import com.example.voucherflow.identity.model.Role;
import com.example.voucherflow.issuance.ClaimService;
import com.example.voucherflow.reconciliation.ReconciliationStore.Lease;
import com.example.voucherflow.redemption.RedemptionService;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import tools.jackson.databind.ObjectMapper;

/** 两个扫描者争用同一主库。真实 JVM 中断由 test-reconciliation-takeover.ps1 另行验证。 */
@TestPropertySource(
        properties = {
            "voucherflow.reconciliation.interval-ms=3600000",
            "voucherflow.reconciliation.batch-size=12"
        })
class ReconciliationContentionIT extends MySqlIntegrationTest {
    private static final int PAGE = 12;
    private static final int ORDERS = 4 * PAGE;
    private static final int DEFAULT_INTERVAL_MS = 3000;

    @Autowired CampaignService campaigns;
    @Autowired ClaimService claims;
    @Autowired RedemptionService redemptions;
    @Autowired LocalReconciliationService accounting;
    @Autowired ReconciliationWorker worker;
    @Autowired ObjectMapper json;
    @MockitoSpyBean ReconciliationStore store;

    private final Map<Long, AtomicInteger> renewals = new ConcurrentHashMap<>();

    @Test
    void lockedQueueHeadIsSkippedThenRecoveredInOrder() throws Exception {
        long campaign = publish(1);
        long first = store.create(campaign);
        long second = store.create(campaign);
        Lease next;
        // 另一条数据库连接在申请租约的短事务内锁住队首，其他扫描者仍可取得下一项。
        try (var owner = jdbc.getDataSource().getConnection()) {
            owner.setAutoCommit(false);
            try (var lock =
                    owner.prepareStatement(
                            "SELECT id FROM reconciliation_runs WHERE id=? FOR UPDATE")) {
                lock.setLong(1, first);
                try (var row = lock.executeQuery()) {
                    assertThat(row.next()).isTrue();
                    next = store.claim().orElseThrow();
                    assertThat(next.id()).isEqualTo(second);
                }
            } finally {
                owner.rollback();
            }
        }
        var head = store.claim().orElseThrow();
        assertThat(head.id()).isEqualTo(first);
        assertThat(store.claim()).isEmpty();
        worker.process(head);
        worker.process(next);
        assertThat(store.run(first).state()).isEqualTo("COMPLETED");
        assertThat(store.run(second).state()).isEqualTo("COMPLETED");
        assertThat(store.claim()).isEmpty();
    }

    @Test
    void parallelSmallRunAndRedemptionSurviveHandoffAtFrozenCursor() throws Exception {
        long large = publish(ORDERS + 1);
        long small = publish(2);
        var orders = new ArrayList<Long>();
        for (int i = 1; i <= ORDERS; i++) orders.add(issue(large, "large-" + i));
        issue(small, "small-1");
        issue(small, "small-2");
        jdbc.update(
                "INSERT INTO users(username,password_hash,role,store_id) VALUES('shift','unused','CLERK',?)",
                testStoreId());
        List<String> codes =
                jdbc.queryForList(
                        "SELECT redemption_code FROM user_vouchers WHERE campaign_id=? ORDER BY id LIMIT 8",
                        String.class,
                        large);
        assertThat(codes).hasSize(8);

        doAnswer(
                        call -> {
                            Lease lease = call.getArgument(0);
                            boolean renewed = (boolean) call.callRealMethod();
                            if (renewed)
                                renewals.computeIfAbsent(lease.id(), key -> new AtomicInteger())
                                        .incrementAndGet();
                            return renewed;
                        })
                .when(store)
                .renew(any(Lease.class));

        var pool = jdbc.getDataSource().unwrap(HikariDataSource.class).getHikariPoolMXBean();
        var peakActive = new AtomicInteger();
        var peakWaiting = new AtomicInteger();
        var measurements = new ConcurrentHashMap<String, Object>();
        try (var sampler = Executors.newSingleThreadScheduledExecutor()) {
            sampler.scheduleAtFixedRate(
                    () -> {
                        peakActive.accumulateAndGet(pool.getActiveConnections(), Math::max);
                        peakWaiting.accumulateAndGet(
                                pool.getThreadsAwaitingConnection(), Math::max);
                    },
                    0,
                    2,
                    MILLISECONDS);
            measurements.put("parallel", parallel(large, small, orders, codes));
            measurements.put("singleScanner", serial(large, small, 0));
            measurements.put("pacedScanner", serial(large, small, DEFAULT_INTERVAL_MS));
            measurements.put("arrivals", arrivals(large, small));
        }
        var totals = accounting.inspect(large);
        assertThat(totals.consistent()).isTrue();
        assertThat(totals.usedCount()).isEqualTo(codes.size());
        assertThat(accounting.inspect(small).consistent()).isTrue();
        assertThat(store.claim()).isEmpty();
        measurements.put("batchSize", PAGE);
        measurements.put("poolSampleIntervalMs", 2);
        measurements.put("peakActiveSample", peakActive.get());
        measurements.put("peakWaitingSample", peakWaiting.get());
        var report = Path.of("target/reconciliation-contention/result.json");
        Files.createDirectories(report.getParent());
        Files.writeString(
                report, json.writerWithDefaultPrettyPrinter().writeValueAsString(measurements));
    }

    private Map<String, Object> parallel(
            long large, long small, List<Long> orders, List<String> codes) throws Exception {
        var largeRun = new TimedRun(large);
        largeRun.scan(store.claim().orElseThrow());
        var checkpoint = store.run(largeRun.id);
        assertThat(checkpoint.scannedCount()).isEqualTo(PAGE);
        Lease stale = store.claim().orElseThrow();
        assertThat(stale.cursor()).isEqualTo(orders.get(PAGE - 1));
        assertThat(stale.accounting().valid()).isTrue();
        // 第二页已批量复查、尚未提交游标时挂起旧扫描者，保留其内存中的旧批次。
        var blocked = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        var pauseOnce = new AtomicBoolean(true);
        doAnswer(
                        call -> {
                            var row = call.callRealMethod();
                            if (pauseOnce.getAndSet(false)) {
                                blocked.countDown();
                                assertThat(resume.await(30, SECONDS)).isTrue();
                            }
                            return row;
                        })
                .when(store)
                .localOrders(org.mockito.ArgumentMatchers.anyList());

        TimedRun smallRun;
        List<Long> redemptionTimes;
        long takeoverStarted;
        try (var executor = Executors.newFixedThreadPool(2)) {
            var old = executor.submit(() -> worker.process(stale));
            try {
                assertThat(blocked.await(10, SECONDS)).isTrue();
                smallRun = new TimedRun(small);
                var cashDesk = executor.submit(() -> redeem(codes));
                smallRun.scan(store.claim().orElseThrow());
                redemptionTimes = cashDesk.get(15, SECONDS);
                assertThat(store.claim()).isEmpty();
                assertThat(issue(large, "after-cutoff")).isGreaterThan(stale.upperOrderId());
                assertThat(store.run(largeRun.id).scannedCount()).isEqualTo(PAGE);

                takeoverStarted = System.nanoTime();
                assertThat(
                                jdbc.update(
                                        """
                        UPDATE reconciliation_runs SET lease_until=UTC_TIMESTAMP(3)-INTERVAL 1 SECOND
                        WHERE id=? AND lease_token=? AND state='RUNNING'
                        """,
                                        stale.id(),
                                        stale.token()))
                        .isOne();
                Lease next = store.claim().orElseThrow();
                assertThat(next.id()).isEqualTo(stale.id());
                assertThat(next.token()).isNotEqualTo(stale.token());
                assertThat(next.cursor()).isEqualTo(stale.cursor());
                assertThat(next.upperOrderId()).isEqualTo(stale.upperOrderId());
                assertThat(next.accounting()).isEqualTo(stale.accounting());
                assertThat(store.renew(stale)).isFalse();
                assertThat(
                                store.saveAccounting(
                                        stale,
                                        new ReconciliationStore.Accounting(false, store.now())))
                        .isFalse();
                assertThatThrownBy(() -> store.advance(stale, stale.upperOrderId(), ORDERS, true))
                        .isInstanceOf(IllegalStateException.class);
                resume.countDown();
                old.get(10, SECONDS);
                assertThat(store.run(largeRun.id).lastSeenId()).isEqualTo(checkpoint.lastSeenId());
                largeRun.scan(next);
            } finally {
                resume.countDown();
            }
        }
        for (int page = 2; page < ORDERS / PAGE; page++) largeRun.scan(store.claim().orElseThrow());
        long resumedMs = elapsed(takeoverStarted);
        assertThat(store.run(largeRun.id).cutoffAt()).isEqualTo(checkpoint.cutoffAt());
        assertThat(store.run(largeRun.id).upperOrderId()).isEqualTo(checkpoint.upperOrderId());
        return Map.of(
                "large",
                largeRun.summary(ORDERS),
                "small",
                smallRun.summary(2),
                "redemptionMs",
                redemptionTimes,
                "expiredLeaseToCompletionMs",
                resumedMs,
                "staleWriteRejected",
                true,
                "committedBeforeHandoff",
                checkpoint.scannedCount());
    }

    // 同一批 49+2 单分别连续触发、按默认批间隔触发。只断言调度顺序，不把宿主机耗时设为门槛。
    private Map<String, Object> serial(long large, long small, int delayMs)
            throws InterruptedException {
        var largeRun = new TimedRun(large);
        largeRun.scan(store.claim().orElseThrow());
        var smallRun = new TimedRun(small);
        var sequence = new ArrayList<String>();
        for (int i = 0; i <= ORDERS / PAGE; i++) {
            if (delayMs != 0) MILLISECONDS.sleep(delayMs);
            var lease = store.claim().orElseThrow();
            boolean isLarge = lease.id() == largeRun.id;
            sequence.add(isLarge ? "large" : "small");
            (isLarge ? largeRun : smallRun).scan(lease);
        }
        // 插入时大任务已重新排队，因此先扫它的一批，下一轮必须轮到小任务。
        assertThat(sequence).containsExactly("large", "small", "large", "large", "large");
        return Map.of(
                "large",
                largeRun.summary(ORDERS + 1),
                "small",
                smallRun.summary(2),
                "afterSmallSubmission",
                sequence,
                "batchesAheadOfSmall",
                sequence.indexOf("small"),
                "delayMs",
                delayMs);
    }

    // 首次同一微秒入队，此后每次大任务让出队列都追加小任务。优先首扫会饿死续扫，固定 id 则相反。
    private Map<String, Object> arrivals(long large, long small) {
        var largeRun = new TimedRun(large);
        var waiting = new TimedRun(small);
        assertThat(
                        jdbc.update(
                                """
                UPDATE reconciliation_runs SET queued_at=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE id IN (?,?)
                """,
                                largeRun.id,
                                waiting.id))
                .isEqualTo(2);
        var plan =
                jdbc.queryForList("EXPLAIN " + ReconciliationStore.CLAIM_SQL, true).stream()
                        .filter(row -> "r".equals(row.get("table")))
                        .findFirst()
                        .orElseThrow();
        assertThat(plan.get("key")).isEqualTo("ix_reconciliation_claimable");
        assertThat(String.valueOf(plan.get("Extra"))).doesNotContain("Using filesort");
        var sequence = new ArrayList<String>();
        for (int i = 0; i <= ORDERS / PAGE; i++) {
            largeRun.scan(store.claim().orElseThrow());
            sequence.add("large");
            var newer = i < ORDERS / PAGE ? new TimedRun(small) : null;
            waiting.scan(store.claim().orElseThrow());
            waiting.summary(2);
            sequence.add("small");
            waiting = newer;
        }
        return Map.of(
                "large",
                largeRun.summary(ORDERS + 1),
                "order",
                sequence,
                "index",
                plan.get("key"),
                "smallRuns",
                sequence.size() / 2);
    }

    private final class TimedRun {
        final long requested = System.nanoTime();
        final long id;
        long firstMs = -1;
        long finishedMs = -1;

        TimedRun(long campaign) {
            id = store.create(campaign);
        }

        void scan(Lease lease) {
            assertThat(lease.id()).isEqualTo(id);
            if (firstMs < 0) firstMs = elapsed(requested);
            worker.process(lease);
            if ("COMPLETED".equals(store.run(id).state())) finishedMs = elapsed(requested);
        }

        Map<String, Object> summary(int expected) {
            var result = store.run(id);
            assertThat(result.state()).isEqualTo("COMPLETED");
            assertThat(result.scannedCount()).isEqualTo(expected);
            assertThat(result.lastSeenId()).isEqualTo(result.upperOrderId());
            assertThat(store.diffs(id, 0, 1)).isEmpty();
            assertThat(finishedMs).isGreaterThanOrEqualTo(firstMs);
            return Map.of(
                    "firstScanMs",
                    firstMs,
                    "completionMs",
                    finishedMs,
                    "rows",
                    result.scannedCount(),
                    "successfulRenewals",
                    renewals.get(id).get());
        }
    }

    private List<Long> redeem(List<String> codes) {
        return as(
                "shift",
                Role.CLERK,
                () ->
                        codes.stream()
                                .map(
                                        code -> {
                                            long started = System.nanoTime();
                                            var receipt = redemptions.redeemByCode(code);
                                            assertThat(receipt.replayed()).isFalse();
                                            return elapsed(started);
                                        })
                                .toList());
    }

    private long publish(int stock) {
        return as(
                "admin-demo",
                Role.ADMIN,
                () -> {
                    var now = Instant.now();
                    var draft =
                            campaigns.create(
                                    new DraftRequest(
                                            "对账交接",
                                            "",
                                            stock,
                                            now.minusSeconds(1),
                                            now.plusSeconds(600),
                                            now.plusSeconds(1200),
                                            FulfillmentMode.LOCAL,
                                            null,
                                            null,
                                            null,
                                            testStoreId(),
                                            "饮品",
                                            "到店兑换",
                                            ClaimMode.DIRECT));
                    long id = Long.parseLong(draft.id());
                    campaigns.publish(id);
                    return id;
                });
    }

    private long issue(long campaign, String name) {
        jdbc.update(
                "INSERT INTO users(username,password_hash,role) VALUES(?,'unused','USER')", name);
        return as(name, Role.USER, () -> Long.parseLong(claims.claim(campaign).orderId()));
    }

    private <T> T as(String name, Role role, Supplier<T> operation) {
        var id = jdbc.queryForObject("SELECT id FROM users WHERE username=?", Long.class, name);
        var principal = new LoginPrincipal(id, name, role, null);
        SecurityContextHolder.getContext()
                .setAuthentication(
                        UsernamePasswordAuthenticationToken.authenticated(
                                principal, null, principal.getAuthorities()));
        try {
            return operation.get();
        } finally {
            SecurityContextHolder.clearContext();
        }
    }

    private static long elapsed(long start) {
        return (System.nanoTime() - start) / 1_000_000;
    }
}
