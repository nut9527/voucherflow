package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.example.voucherflow.campaign.CampaignDtos.DraftRequest;
import com.example.voucherflow.campaign.CampaignService;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.identity.LoginPrincipal;
import com.example.voucherflow.identity.model.Role;
import com.example.voucherflow.inventory.StockUnitPool;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper.Admission;
import com.example.voucherflow.queue.mapper.ClaimInboxWorkerMapper;
import com.example.voucherflow.support.MySqlIntegrationTest;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.ConfigurableTransactionManager;
import org.springframework.transaction.TransactionExecution;
import org.springframework.transaction.TransactionExecutionListener;
import org.springframework.transaction.support.TransactionTemplate;

/** 显式运行的 MySQL 对照实验。用同一实例交替执行严格原子批次和生产隔离入口。 */
@TestPropertySource(
        properties = {
            "voucherflow.inventory.local-buckets=1",
            "voucherflow.inventory.unit-pool-low-water=1",
            "voucherflow.inventory.unit-pool-target=480",
            "voucherflow.inventory.unit-pool-publication-enabled=true",
            "voucherflow.messaging.inbox-producer-enabled=true",
            "voucherflow.messaging.inbox-route-enabled=true",
            "voucherflow.messaging.inbox-sellout-enabled=true",
            "voucherflow.messaging.ticket-secret=inbox-benchmark-test-only-at-least-32-bytes",
            "voucherflow.messaging.inbox-capacity-per-campaign=480"
        })
class ClaimInboxIsolationCheck extends MySqlIntegrationTest {
    private static final int BATCH = 24;
    private static final int STOCK = 480;
    private static final int CAMPAIGNS = 5;
    private static final int ROUNDS = 5;

    @Autowired private CampaignService campaigns;
    @Autowired private ClaimInboxAdmission admission;
    @Autowired private ClaimInboxProcessor processor;
    @Autowired private ClaimDecisions decisions;
    @Autowired private ClaimInboxAdmissionMapper inbox;
    @Autowired private TransactionTemplate transaction;

    private int process(long id, boolean strict) {
        return strict ? processor.process(id, BATCH) : processor.processRecovering(id, BATCH);
    }

    @Test
    void repairedSlotReturnsOnScheduleWithoutChangingTheDueTime(
            @Autowired ClaimInboxWorkerMapper pending, @Autowired StockUnitPool stock) {
        String name = UUID.randomUUID().toString();
        jdbc.update(
                "INSERT INTO users(username,password_hash,role) VALUES (?, 'unused', 'USER')",
                name);
        long owner = jdbc.queryForObject("SELECT id FROM users WHERE username=?", Long.class, name);
        long id = publish(1);
        UUID claim = admission.submit(id, owner);
        assertThat(
                        jdbc.update(
                                "UPDATE claim_inbox_slots SET occupied=0 WHERE campaign_id=? AND occupied=1",
                                id))
                .isOne();
        assertThat(processor.processRecovering(id, BATCH)).isZero();
        assertThat(
                        jdbc.update(
                                """
                UPDATE claim_inbox_slots s JOIN claim_inbox i ON s.campaign_id=i.campaign_id AND s.slot_id=i.slot_id
                SET s.occupied=1 WHERE i.claim_id=? AND i.status='PENDING' AND s.occupied=0
                """,
                                claim.toString()))
                .isOne();
        assertThat(processor.processRecovering(id, BATCH)).isZero();
        var replacement =
                new ClaimInboxWorker(pending, processor, Optional.empty(), stock, 2, BATCH);
        try {
            replacement.start();
            await().atMost(Duration.ofSeconds(45))
                    .until(
                            () ->
                                    decisions
                                            .find(claim, owner)
                                            .orElseThrow()
                                            .status()
                                            .equals("FULFILLED"));
        } finally {
            replacement.stop();
        }
        check(id, 1);
        long delay =
                jdbc.queryForObject(
                        """
                SELECT TIMESTAMPDIFF(MICROSECOND,i.available_at,r.decided_at) FROM claim_inbox i
                JOIN claim_results r ON i.claim_id=r.claim_id WHERE i.claim_id=? AND i.status='DONE'
                """,
                        Long.class,
                        claim.toString());
        assertThat(delay).isNotNegative();
        System.out.printf("INBOX_CHECK scheduledRecoveryDelayUs=%d%n", delay);
    }

    @Test
    void compareBatches() {
        String prefix = UUID.randomUUID().toString().substring(0, 12);
        jdbc.batchUpdate(
                "INSERT INTO users(username,password_hash,role) VALUES (?, 'unused', 'USER')",
                IntStream.range(0, STOCK).mapToObj(i -> new Object[] {prefix + i}).toList());
        var users =
                jdbc.queryForList(
                        "SELECT id FROM users WHERE username LIKE ? ORDER BY id",
                        Long.class,
                        prefix + "%");
        assertThat(users).hasSize(STOCK);
        for (int position : new int[] {0, 1, 12, 24}) {
            fault(users, position, true);
            fault(users, position, false);
        }

        var manager = (ConfigurableTransactionManager) transaction.getTransactionManager();
        var counter = new Starts();
        manager.addListener(counter);
        try {
            var control = new Sample(true);
            var recovering = new Sample(false);
            for (int round = 0; round <= ROUNDS; round++)
                healthy(users, round, counter, control, recovering);
            control.reportTotal();
            recovering.reportTotal();
        } finally {
            manager.getTransactionExecutionListeners().remove(counter);
        }
    }

    private void fault(List<Long> users, int position, boolean strict) {
        long id = publish(BATCH);
        var claims = new LinkedHashMap<UUID, Long>();
        users.stream().limit(BATCH).forEach(user -> claims.put(admission.submit(id, user), user));
        int slot = 0;
        if (position > 0) {
            slot =
                    jdbc.queryForObject(
                            """
                    SELECT slot_id FROM claim_inbox WHERE campaign_id=?
                    ORDER BY available_at,claim_id LIMIT 1 OFFSET ?
                    """,
                            Integer.class,
                            id,
                            position - 1);
            assertThat(
                            jdbc.update(
                                    "UPDATE claim_inbox_slots SET occupied=0 WHERE campaign_id=? AND slot_id=?",
                                    id,
                                    slot))
                    .isOne();
        }
        int expected = position == 0 ? BATCH : strict ? 0 : BATCH - 1;
        for (int i = 0; i < (position == 0 ? 1 : 3); i++) {
            if (strict && position > 0) {
                assertThatThrownBy(() -> process(id, true))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("SQL inbox batch state changed");
            } else {
                assertThat(process(id, strict)).isEqualTo(i == 0 ? expected : 0);
            }
            check(id, expected);
        }
        if (position > 0) {
            assertThat(
                            jdbc.queryForObject(
                                    """
                    SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=? AND slot_id=? AND status='PENDING'
                    """,
                                    Integer.class,
                                    id,
                                    slot))
                    .isOne();
            assertThat(
                            jdbc.update(
                                    "UPDATE claim_inbox_slots SET occupied=1 WHERE campaign_id=? AND slot_id=?",
                                    id,
                                    slot))
                    .isOne();
            // 故障对照不把调度等待算入处理耗时。将修复项提前到期，仍通过原入口取件。
            jdbc.update(
                    "UPDATE claim_inbox SET available_at=UTC_TIMESTAMP(3) WHERE campaign_id=? AND status='PENDING'",
                    id);
            assertThat(process(id, strict)).isEqualTo(BATCH - expected);
        }
        check(id, BATCH);
        claims.forEach(
                (claim, user) ->
                        assertThat(decisions.find(claim, user))
                                .get()
                                .extracting(ClaimDecisions.Result::status)
                                .isEqualTo("FULFILLED"));
        int occupied =
                jdbc.queryForObject(
                        "SELECT COUNT(*) FROM claim_inbox_slots WHERE campaign_id=? AND occupied=1",
                        Integer.class,
                        id);
        assertThat(occupied).isZero();
        System.out.printf(
                "INBOX_CHECK strict=%s position=%d issuedBeforeRepair=%d verified=%d occupied=%d%n",
                strict, position, expected, claims.size(), occupied);
    }

    private void healthy(
            List<Long> users, int round, Starts counter, Sample control, Sample recovering) {
        long[] ids = new long[2 * CAMPAIGNS];
        for (int i = 0; i < ids.length; i++) ids[i] = seed(users);
        long waits = metric("Innodb_row_lock_waits");
        long waitMs = metric("Innodb_row_lock_time");
        for (int campaign = 0; campaign < ids.length; campaign++) {
            for (int i = 0; i < STOCK / BATCH; i++) {
                // 相邻活动用 ABBA 和 BAAB，避免总是一侧处理活动首批或尾批。
                boolean strict = (i % 4 == 0 || i % 4 == 3) == (campaign % 2 == 0);
                var sample = strict ? control : recovering;
                int before = counter.count;
                long start = System.nanoTime();
                int completed = process(ids[campaign], strict);
                sample.record(System.nanoTime() - start, counter.count - before);
                assertThat(completed).isEqualTo(BATCH);
            }
        }
        waits = metric("Innodb_row_lock_waits") - waits;
        waitMs = metric("Innodb_row_lock_time") - waitMs;
        for (long id : ids) check(id, STOCK);
        System.out.printf(
                "INBOX_CHECK jointRound=%d rowWaits=%d waitMs=%d%n", round, waits, waitMs);
        control.finish(round);
        recovering.finish(round);
    }

    private static final class Sample {
        private final boolean strict;
        private final long[] elapsed = new long[CAMPAIGNS * STOCK / BATCH];
        private final long[] measured = new long[ROUNDS * elapsed.length];
        private int index;

        Sample(boolean strict) {
            this.strict = strict;
        }

        void record(long nanos, int transactions) {
            assertThat(transactions).isOne();
            elapsed[index++] = nanos;
        }

        void finish(int round) {
            assertThat(index).isEqualTo(elapsed.length);
            if (round > 0) System.arraycopy(elapsed, 0, measured, (round - 1) * index, index);
            report(String.valueOf(round), elapsed);
            index = 0;
        }

        void reportTotal() {
            report("total", measured);
        }

        private void report(String round, long[] times) {
            Arrays.sort(times);
            long nanos = Arrays.stream(times).sum();
            long p95 = times[(int) Math.ceil(times.length * .95) - 1];
            System.out.printf(
                    Locale.ROOT,
                    "INBOX_CHECK strict=%s round=%s batches=%d issues=%d ns=%d rate=%.2f "
                            + "p95ms=%.3f transactions=%d%n",
                    strict,
                    round,
                    times.length,
                    times.length * BATCH,
                    nanos,
                    times.length * BATCH * 1e9 / nanos,
                    p95 / 1e6,
                    times.length);
        }
    }

    private long metric(String name) {
        return jdbc.queryForObject(
                "SHOW GLOBAL STATUS LIKE '" + name + "'", (rs, row) -> rs.getLong(2));
    }

    private void check(long id, int issued) {
        for (String table : List.of("claim_results", "fulfillment_orders", "user_vouchers")) {
            assertThat(
                            jdbc.queryForObject(
                                    "SELECT COUNT(*) FROM " + table + " WHERE campaign_id=?",
                                    Integer.class,
                                    id))
                    .as(table)
                    .isEqualTo(issued);
        }
        assertThat(
                        jdbc.queryForObject(
                                "SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=? AND status='DONE'",
                                Integer.class,
                                id))
                .isEqualTo(issued);
    }

    // 健康组提前填满待办，计时不含用户创建、发布及入口受理。
    private long seed(List<Long> users) {
        long id = publish(STOCK);
        transaction.executeWithoutResult(
                status -> {
                    var slots = inbox.lockFreeSlots(id, STOCK);
                    assertThat(slots).hasSize(STOCK);
                    var rows =
                            IntStream.range(0, STOCK)
                                    .mapToObj(
                                            i ->
                                                    new Admission(
                                                            users.get(i),
                                                            ClaimCommand.idFor(id, users.get(i))
                                                                    .toString(),
                                                            slots.get(i)))
                                    .toList();
                    assertThat(inbox.occupySlots(id, slots)).isEqualTo(STOCK);
                    assertThat(inbox.insert(id, rows)).isEqualTo(STOCK);
                });
        return id;
    }

    private long publish(int stock) {
        long admin =
                jdbc.queryForObject("SELECT id FROM users WHERE username='admin-demo'", Long.class);
        var principal = new LoginPrincipal(admin, "admin-demo", Role.ADMIN, null);
        SecurityContextHolder.getContext()
                .setAuthentication(
                        UsernamePasswordAuthenticationToken.authenticated(
                                principal, null, List.of()));
        try {
            var now = Instant.now();
            var created =
                    campaigns.create(
                            new DraftRequest(
                                    "发券批次对照",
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
                                    ClaimMode.QUEUED,
                                    2,
                                    ClaimDispatch.SQL_INBOX));
            long id = Long.parseLong(created.id());
            campaigns.publish(id);
            return id;
        } finally {
            SecurityContextHolder.clearContext();
        }
    }

    private static final class Starts implements TransactionExecutionListener {
        private final Thread worker = Thread.currentThread();
        private int count;

        @Override
        public void afterBegin(TransactionExecution tx, Throwable failure) {
            if (Thread.currentThread() == worker && failure == null) count++;
        }
    }
}
