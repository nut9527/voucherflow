package com.example.voucherflow.reconciliation;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doAnswer;

import com.example.voucherflow.identity.LoginPrincipal;
import com.example.voucherflow.identity.model.Role;
import com.example.voucherflow.reconciliation.ReconciliationStore.Lease;
import com.example.voucherflow.redemption.RedemptionService;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

/** 显式运行。两组都使用批量复查和真实 tick，在调用结束后按生产默认间隔等待。 */
@TestPropertySource(
        properties = {
            "voucherflow.reconciliation.interval-ms=3600000",
            "voucherflow.reconciliation.batch-size=200",
            "voucherflow.write-isolation.enabled=false",
            "spring.datasource.hikari.maximum-pool-size=16"
        })
class ReconciliationSchedulingCheck extends MySqlIntegrationTest {
    private static final int PAGE = 200;
    private static final int ORDERS = 5 * PAGE;
    private static final int REDEEMS_PER_LEASE = 8;
    private static final int DELAY_MS = 3000;

    @Autowired ReconciliationProperties properties;
    @Autowired ReconciliationWorker worker;
    @Autowired LocalReconciliationService accounting;
    @Autowired RedemptionService redemptions;
    @MockitoSpyBean ReconciliationStore store;

    @Test
    void compareSchedulingWithParallelRedemptions() throws Exception {
        jdbc.update(
                "INSERT INTO users(username,password_hash,role,store_id) VALUES('scan-clerk','unused','CLERK',?)",
                testStoreId());
        long id =
                jdbc.queryForObject("SELECT id FROM users WHERE username='scan-clerk'", Long.class);
        var clerk = new LoginPrincipal(id, "scan-clerk", Role.CLERK, null);
        // 预热核销、账目统计与一整页扫描，预热数据不计入两组。
        long warm = ReconciliationScanCheck.seed(jdbc, testStoreId(), PAGE);
        for (String code : codes(warm, REDEEMS_PER_LEASE)) redeem(clerk, code);
        long warmRun = store.create(warm);
        worker.tick();
        assertFinished(warmRun, PAGE);
        int previous = properties.getMaxBatchesPerTick();
        try {
            for (int round = 1; round <= 3; round++) {
                measure(clerk, round, round == 2 ? 4 : 1);
                measure(clerk, round, round == 2 ? 1 : 4);
            }
        } finally {
            properties.setMaxBatchesPerTick(previous);
        }
    }

    private void measure(LoginPrincipal clerk, int round, int limit) throws Exception {
        properties.setMaxBatchesPerTick(limit);
        long large = ReconciliationScanCheck.seed(jdbc, testStoreId(), ORDERS);
        long small = ReconciliationScanCheck.seed(jdbc, testStoreId(), 2);
        int batches = ORDERS / PAGE + 1;
        var codes = codes(large, batches * REDEEMS_PER_LEASE);
        var dataSource = jdbc.getDataSource().unwrap(HikariDataSource.class);
        var pool = dataSource.getHikariPoolMXBean();
        var peakActive = new AtomicInteger();
        var peakWaiting = new AtomicInteger();
        var minIdle = new AtomicInteger(dataSource.getMaximumPoolSize());
        var order = new StringBuilder();
        var firstSmall = new ArrayList<Long>();
        var receipts = new ArrayList<Future<Long>>();
        try (var counters = Executors.newSingleThreadScheduledExecutor();
                var tills = (ThreadPoolExecutor) Executors.newFixedThreadPool(REDEEMS_PER_LEASE)) {
            tills.prestartAllCoreThreads();
            counters.scheduleAtFixedRate(
                    () -> {
                        peakActive.accumulateAndGet(pool.getActiveConnections(), Math::max);
                        peakWaiting.accumulateAndGet(
                                pool.getThreadsAwaitingConnection(), Math::max);
                        minIdle.accumulateAndGet(pool.getIdleConnections(), Math::min);
                    },
                    0,
                    2,
                    MILLISECONDS);
            // 每次成功领取租约，以相同突发量并行核销。调度等待期不注入额外流量。
            doAnswer(
                            call -> {
                                @SuppressWarnings("unchecked")
                                var next = (Optional<Lease>) call.callRealMethod();
                                next.ifPresent(
                                        lease -> {
                                            order.append(lease.campaignId() == large ? 'L' : 'S');
                                            if (lease.campaignId() == small)
                                                firstSmall.add(System.nanoTime());
                                            for (int i = 0; i < REDEEMS_PER_LEASE; i++) {
                                                String code = codes.get(receipts.size());
                                                receipts.add(
                                                        tills.submit(() -> redeem(clerk, code)));
                                            }
                                        });
                                return next;
                            })
                    .when(store)
                    .claim();

            long start = System.nanoTime();
            long largeRun = store.create(large);
            long requestedSmall = System.nanoTime();
            long smallRun = store.create(small);
            long work = 0;
            int ticks = 0;
            while (order.length() < batches) {
                if (ticks++ > 0) MILLISECONDS.sleep(DELAY_MS);
                int previous = order.length();
                long tickStart = System.nanoTime();
                worker.tick();
                work += System.nanoTime() - tickStart;
                assertThat(order.length() - previous).isBetween(1, limit);
            }
            long elapsed = System.nanoTime() - start;
            assertThat(order.toString()).isEqualTo("LSLLLL");
            if (limit > 1) assertThat(ticks).isLessThan(batches);
            assertThat(firstSmall).hasSize(1);
            assertThat(receipts).hasSize(codes.size());
            var times = new ArrayList<Long>();
            for (var receipt : receipts) times.add(receipt.get(5, SECONDS));
            times.sort(Long::compare);
            long p95 = times.get((int) Math.ceil(times.size() * .95) - 1);
            assertFinished(largeRun, ORDERS);
            assertFinished(smallRun, 2);
            var stats = accounting.inspect(large);
            assertThat(stats.consistent()).isTrue();
            assertThat(stats.usedCount()).isEqualTo(codes.size());
            System.out.printf(
                    Locale.ROOT,
                    "SCHEDULE_CHECK round=%d limit=%d intervalMs=%d ticks=%d order=%s largeRows=%d "
                            + "smallRows=2 firstSmallMs=%.3f elapsedMs=%.3f activeMs=%.3f redemptionCount=%d "
                            + "redemptionP95Ms=%.3f poolMax=%d peakActive=%d minIdle=%d peakWaiting=%d sampleMs=2%n",
                    round,
                    limit,
                    DELAY_MS,
                    ticks,
                    order,
                    ORDERS,
                    (firstSmall.getFirst() - requestedSmall) / 1e6,
                    elapsed / 1e6,
                    work / 1e6,
                    times.size(),
                    p95 / 1e6,
                    dataSource.getMaximumPoolSize(),
                    peakActive.get(),
                    minIdle.get(),
                    peakWaiting.get());
        }
    }

    @Test
    void oneIdleConnectionDoesNotAdmitExtraBatches() throws Exception {
        long campaign = ReconciliationScanCheck.seed(jdbc, testStoreId(), PAGE + 1);
        long run = store.create(campaign);
        var pool = jdbc.getDataSource().unwrap(HikariDataSource.class);
        var held = new ArrayList<Connection>();
        try {
            while (held.size() < pool.getMaximumPoolSize() - 1) held.add(pool.getConnection());
            worker.tick();
            assertThat(store.run(run).scannedCount()).isEqualTo(PAGE);
        } finally {
            for (var connection : held) connection.close();
        }
        worker.tick();
        assertFinished(run, PAGE + 1);
    }

    private List<String> codes(long campaign, int count) {
        var codes =
                jdbc.queryForList(
                        "SELECT redemption_code FROM user_vouchers WHERE campaign_id=? ORDER BY id LIMIT ?",
                        String.class,
                        campaign,
                        count);
        assertThat(codes).hasSize(count);
        return codes;
    }

    private long redeem(LoginPrincipal clerk, String code) {
        SecurityContextHolder.getContext()
                .setAuthentication(
                        UsernamePasswordAuthenticationToken.authenticated(
                                clerk, null, clerk.getAuthorities()));
        try {
            long started = System.nanoTime();
            var receipt = redemptions.redeemByCode(code);
            long nanos = System.nanoTime() - started;
            assertThat(receipt.replayed()).isFalse();
            return nanos;
        } finally {
            SecurityContextHolder.clearContext();
        }
    }

    private void assertFinished(long run, int rows) {
        var result = store.run(run);
        assertThat(result.state()).isEqualTo("COMPLETED");
        assertThat(result.scannedCount()).isEqualTo(rows);
        assertThat(result.lastSeenId()).isEqualTo(result.upperOrderId());
        assertThat(store.diffs(run, 0, 1)).isEmpty();
    }
}
