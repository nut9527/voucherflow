package com.example.voucherflow.queue;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.example.voucherflow.campaign.CampaignDtos.DraftRequest;
import com.example.voucherflow.campaign.CampaignService;
import com.example.voucherflow.campaign.mapper.CampaignMapper;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.identity.LoginPrincipal;
import com.example.voucherflow.identity.model.Role;
import com.example.voucherflow.inventory.StockUnitPool;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper;
import com.example.voucherflow.queue.mapper.ClaimInboxWorkerMapper;
import com.example.voucherflow.queue.mapper.ClaimInboxWorkerMapper.Pending;
import com.example.voucherflow.reconciliation.LocalReconciliationService;
import com.example.voucherflow.support.MySqlIntegrationTest;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.aopalliance.intercept.MethodInterceptor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.simple.SimpleJdbcInsert;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.ConfigurableTransactionManager;
import org.springframework.transaction.TransactionExecution;
import org.springframework.transaction.TransactionExecutionListener;
import org.springframework.transaction.support.TransactionTemplate;

@TestPropertySource(
        properties = {
            "voucherflow.inventory.local-buckets=1",
            "voucherflow.inventory.unit-pool-low-water=1",
            "voucherflow.inventory.unit-pool-target=24",
            "voucherflow.inventory.unit-pool-publication-enabled=true",
            "voucherflow.messaging.inbox-producer-enabled=true",
            "voucherflow.messaging.inbox-route-enabled=true",
            "voucherflow.messaging.inbox-sellout-enabled=true",
            "voucherflow.messaging.ticket-secret=inbox-worker-test-secret-at-least-32-bytes",
            "voucherflow.messaging.inbox-capacity-per-campaign=24"
        })
class ClaimInboxIsolationIT extends MySqlIntegrationTest {
    @Autowired private CampaignService campaigns;
    @Autowired private ClaimInboxAdmission admission;
    @Autowired private ClaimInboxAdmissionMapper slots;
    @Autowired private ClaimInboxWorkerMapper inbox;
    @Autowired private ClaimInboxProcessor processor;
    @Autowired private ClaimDecisions decisions;
    @Autowired private LocalReconciliationService local;
    @Autowired private TransactionTemplate transaction;

    @ParameterizedTest
    @ValueSource(ints = {1, 12, 24})
    void onlyBrokenSlotWaitsAndTwoWorkersRecoverItsOriginalReceiptOnce(int position)
            throws Exception {
        long campaign = publish(24);
        var batch = enqueue(campaign, 24);
        var broken = batch.get(position - 1);
        setOccupied(campaign, broken, false);

        assertThat(processor.processRecovering(campaign, 24)).isEqualTo(23);
        assertThat(count("claim_results", "1=1", campaign)).isEqualTo(23);
        assertThat(count("user_vouchers", "1=1", campaign)).isEqualTo(23);
        assertThat(
                        count(
                                "claim_inbox",
                                "status='PENDING' AND active_slot_id IS NOT NULL",
                                campaign))
                .isOne();
        assertThat(batch)
                .allSatisfy(
                        row ->
                                assertThat(result(row).status())
                                        .isEqualTo(row.equals(broken) ? "QUEUED" : "FULFILLED"));
        long anotherOwner = batch.get(position % batch.size()).userId();
        assertThat(decisions.find(UUID.fromString(broken.claimId()), anotherOwner)).isEmpty();
        assertThat(admission.submit(campaign, broken.userId()).toString())
                .isEqualTo(broken.claimId());
        transaction.executeWithoutResult(
                tx ->
                        assertThat(slots.lockFreeSlots(campaign, 24))
                                .hasSize(23)
                                .doesNotContain(broken.slotId()));
        assertThat(
                        jdbc.queryForObject(
                                """
                SELECT i.available_at > h.last_seen_at FROM claim_inbox i
                JOIN claim_inbox_isolations h ON h.claim_id=i.claim_id
                WHERE i.claim_id=? AND h.attempts=1
                """,
                                Boolean.class,
                                broken.claimId()))
                .isTrue();

        // 跳过退避等待，再次命中同一处坏数据，不能把它判成失败或提前归还名额。
        makeDue(broken);
        assertThat(processor.processRecovering(campaign, 24)).isZero();
        assertThat(result(broken).status()).isEqualTo("QUEUED");
        setOccupied(campaign, broken, true);
        makeDue(broken);
        var start = new CyclicBarrier(2);
        Callable<Integer> recover =
                () -> {
                    start.await(5, SECONDS);
                    return processor.processRecovering(campaign, 24);
                };
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = workers.submit(recover);
            var second = workers.submit(recover);
            assertThat(first.get(5, SECONDS) + second.get(5, SECONDS)).isOne();
        }
        assertThat(processor.processRecovering(campaign, 24)).isZero();
        assertThat(batch)
                .allSatisfy(row -> assertThat(result(row).status()).isEqualTo("FULFILLED"));
        assertThat(
                        jdbc.queryForObject(
                                """
                SELECT attempts FROM claim_inbox_isolations WHERE claim_id=?
                AND reason='SLOT_NOT_OCCUPIED' AND last_seen_at>=first_seen_at
                """,
                                Integer.class,
                                broken.claimId()))
                .isEqualTo(2);
        assertSettled(campaign, 24, 24);
    }

    @Test
    void selloutRequiresARealDecisionAndDisabledCampaignStillIsolatesOnlyBrokenSlots() {
        long sold = publish(1);
        var issued = enqueue(sold, 1).getFirst();
        assertThat(processor.processRecovering(sold, 24)).isOne();
        var waiting = enqueue(sold, 2);
        setOccupied(sold, waiting.getFirst(), false);
        assertThat(processor.processRecovering(sold, 24)).isOne();
        assertThat(result(issued).status()).isEqualTo("FULFILLED");
        assertThat(result(waiting.getFirst()).status()).isEqualTo("QUEUED");
        assertThat(result(waiting.getLast()).reason()).isEqualTo("OUT_OF_STOCK");
        assertThat(count("claim_inbox_sellouts", "1=1", sold)).isOne();
        setOccupied(sold, waiting.getFirst(), true);
        makeDue(waiting.getFirst());
        assertThat(processor.processRecovering(sold, 24)).isOne();
        assertThat(result(waiting.getFirst()).reason()).isEqualTo("OUT_OF_STOCK");
        assertSettled(sold, 3, 1);

        long disabled = publish(4);
        var batch = enqueue(disabled, 4);
        var bad = List.of(batch.getFirst(), batch.getLast());
        bad.forEach(row -> setOccupied(disabled, row, false));
        asAdmin(() -> campaigns.disable(disabled));
        assertThat(processor.processRecovering(disabled, 24)).isEqualTo(2);
        for (var row : bad) {
            assertThat(result(row).status()).isEqualTo("QUEUED");
            setOccupied(disabled, row, true);
            makeDue(row);
        }
        assertThat(processor.processRecovering(disabled, 24)).isEqualTo(2);
        assertThat(batch)
                .allSatisfy(row -> assertThat(result(row).reason()).isEqualTo("CAMPAIGN_DISABLED"));
        assertSettled(disabled, 4, 0);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void lockConflictRetriesOnceWithoutIsolatingAnyClaim(
            int failures,
            @Autowired CampaignMapper rows,
            @Autowired LocalClaimBatchWriter writer,
            @Autowired StockUnitPool stock,
            @Autowired MeterRegistry metrics) {
        long campaign = publish(2);
        var batch = enqueue(campaign, 2);
        var attempts = new AtomicInteger();
        var proxy = new ProxyFactory(inbox);
        proxy.addAdvice(
                (MethodInterceptor)
                        call -> {
                            if (call.getMethod().getName().equals("release")
                                    && attempts.incrementAndGet() <= failures) {
                                throw new CannotAcquireLockException(
                                        "injected after writing both orders");
                            }
                            return call.proceed();
                        });
        var worker =
                new ClaimInboxProcessor(
                        rows,
                        (ClaimInboxWorkerMapper) proxy.getProxy(),
                        writer,
                        stock,
                        decisions,
                        transaction,
                        Optional.empty(),
                        metrics,
                        true);
        if (failures == 1) {
            assertThat(worker.processRecovering(campaign, 2)).isEqualTo(2);
        } else {
            assertThatThrownBy(() -> worker.processRecovering(campaign, 2))
                    .isInstanceOf(CannotAcquireLockException.class);
            assertThat(count("claim_results", "1=1", campaign)).isZero();
            assertThat(processor.processRecovering(campaign, 2)).isEqualTo(2);
        }
        assertThat(attempts.get()).isEqualTo(2);
        for (var row : batch) {
            assertThat(
                            jdbc.queryForObject(
                                    "SELECT COUNT(*) FROM claim_inbox_isolations WHERE claim_id=?",
                                    Integer.class,
                                    row.claimId()))
                    .isZero();
        }
        assertSettled(campaign, 2, 2);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void uncertainCommitConsultsDurableResultsBeforePublishing(boolean committed) {
        long campaign = publish(2);
        enqueue(campaign, 2);
        var manager = (ConfigurableTransactionManager) transaction.getTransactionManager();
        var worker = Thread.currentThread();
        // 在真实事务的提交前或提交后丢失应答，两种情况在调用方看到相同的异常。
        var listener =
                new TransactionExecutionListener() {
                    @Override
                    public void beforeCommit(TransactionExecution tx) {
                        if (!committed && Thread.currentThread() == worker)
                            throw new DataAccessResourceFailureException("no reply");
                    }

                    @Override
                    public void afterCommit(TransactionExecution tx, Throwable failure) {
                        if (committed && Thread.currentThread() == worker)
                            throw new DataAccessResourceFailureException("no reply");
                    }
                };
        manager.addListener(listener);
        try {
            if (committed) {
                assertThat(processor.processRecovering(campaign, 2)).isEqualTo(2);
            } else {
                assertThatThrownBy(() -> processor.processRecovering(campaign, 2))
                        .isInstanceOf(DataAccessResourceFailureException.class);
                assertThat(count("claim_results", "1=1", campaign)).isZero();
            }
        } finally {
            manager.getTransactionExecutionListeners().remove(listener);
        }
        assertThat(processor.processRecovering(campaign, 2)).isEqualTo(committed ? 0 : 2);
        assertSettled(campaign, 2, 2);
    }

    @Test
    void unsafeIdentityPausesOnlyThatCampaignAndLeavesTheOriginalReceiptIntact() {
        long unsafe = publish(2);
        var original = enqueue(unsafe, 2).getFirst();
        long other = publish(1);
        enqueue(other, 1);
        jdbc.update(
                "UPDATE claim_inbox SET user_id=? WHERE claim_id=?", user(), original.claimId());
        assertThatThrownBy(() -> processor.processRecovering(unsafe, 24))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("identity mismatch");
        assertThat(inbox.dueCampaigns(16)).contains(other).doesNotContain(unsafe);
        assertThat(processor.processRecovering(unsafe, 24)).isZero();
        assertThat(count("claim_results", "1=1", unsafe)).isZero();
        transaction.executeWithoutResult(
                tx -> assertThat(slots.lockFreeSlots(unsafe, 1)).isEmpty());
        assertThat(processor.processRecovering(other, 1)).isOne();
        jdbc.update(
                "UPDATE claim_inbox SET user_id=? WHERE claim_id=?",
                original.userId(),
                original.claimId());
        jdbc.update(
                "UPDATE claim_inbox_pauses SET retry_at=UTC_TIMESTAMP(3) WHERE campaign_id=?",
                unsafe);
        assertThat(processor.processRecovering(unsafe, 24)).isEqualTo(2);
        assertThat(result(original).status()).isEqualTo("FULFILLED");
        assertSettled(unsafe, 2, 2);
    }

    @Test
    void replacementWorkersSettleRecoveredClaimAndNewArrivalAgainstLastUnit(
            @Autowired StockUnitPool stock) {
        long campaign = publish(1);
        var broken = enqueue(campaign, 1).getFirst();
        setOccupied(campaign, broken, false);
        assertThat(processor.processRecovering(campaign, 24)).isZero();
        // 在故障尚未修复时接管。第一次隔离留下的记录必须能被新 Worker 继续更新。
        makeDue(broken);
        runWorkersUntil(
                stock,
                () ->
                        jdbc.queryForObject(
                                        "SELECT attempts FROM claim_inbox_isolations WHERE claim_id=?",
                                        Integer.class,
                                        broken.claimId())
                                >= 2);
        assertThat(result(broken).status()).isEqualTo("QUEUED");

        long newcomer = user();
        var receipt = admission.submit(campaign, newcomer);
        assertThat(
                        jdbc.queryForObject(
                                "SELECT slot_id FROM claim_inbox WHERE claim_id=?",
                                Integer.class,
                                receipt.toString()))
                .isNotEqualTo(broken.slotId());

        setOccupied(campaign, broken, true);
        makeDue(broken);
        runWorkersUntil(stock, () -> count("claim_inbox", "status='DONE'", campaign) == 2);
        var outcomes = List.of(result(broken), decisions.find(receipt, newcomer).orElseThrow());
        assertThat(outcomes)
                .extracting(ClaimDecisions.Result::status)
                .containsExactlyInAnyOrder("FULFILLED", "REJECTED");
        assertThat(outcomes)
                .filteredOn(result -> "REJECTED".equals(result.status()))
                .extracting(ClaimDecisions.Result::reason)
                .containsExactly("OUT_OF_STOCK");
        assertSettled(campaign, 2, 1);
    }

    private void runWorkersUntil(StockUnitPool stock, Callable<Boolean> done) {
        // 只靠数据库扫描接管，每个线程一次取一笔。
        var replacement = new ClaimInboxWorker(inbox, processor, Optional.empty(), stock, 2, 1);
        try {
            replacement.start();
            await().atMost(Duration.ofSeconds(5)).until(done);
        } finally {
            replacement.stop();
        }
    }

    private List<Pending> enqueue(long campaign, int size) {
        var receipts = new HashMap<Long, UUID>();
        for (int i = 0; i < size; i++) {
            long owner = user();
            receipts.put(owner, admission.submit(campaign, owner));
        }
        // 与 Worker 使用同一个排序，避免时间戳相同导致注入位置偏移。
        var batch = transaction.execute(tx -> inbox.lockDue(campaign, size));
        assertThat(batch)
                .hasSize(size)
                .allSatisfy(
                        row ->
                                assertThat(row.claimId())
                                        .isEqualTo(receipts.get(row.userId()).toString()));
        return batch;
    }

    private void setOccupied(long campaign, Pending row, boolean occupied) {
        assertThat(
                        jdbc.update(
                                "UPDATE claim_inbox_slots SET occupied=? WHERE campaign_id=? AND slot_id=?",
                                occupied,
                                campaign,
                                row.slotId()))
                .isOne();
    }

    private void makeDue(Pending row) {
        assertThat(
                        jdbc.update(
                                """
                UPDATE claim_inbox SET available_at=UTC_TIMESTAMP(3)
                WHERE claim_id=? AND status='PENDING' AND active_slot_id=?
                """,
                                row.claimId(),
                                row.slotId()))
                .isOne();
    }

    private ClaimDecisions.Result result(Pending row) {
        return decisions.find(UUID.fromString(row.claimId()), row.userId()).orElseThrow();
    }

    private void assertSettled(long campaign, int accepted, int issued) {
        assertThat(count("claim_inbox", "status='DONE'", campaign)).isEqualTo(accepted);
        assertThat(count("claim_results", "1=1", campaign)).isEqualTo(accepted);
        for (String table : List.of("fulfillment_orders", "user_vouchers", "stock_ledger")) {
            assertThat(count(table, "1=1", campaign)).as(table).isEqualTo(issued);
        }
        assertThat(count("stock_units", "order_id IS NOT NULL", campaign)).isEqualTo(issued);
        assertThat(count("claim_inbox_slots", "occupied=1", campaign)).isZero();
        assertThat(asAdmin(() -> local.diagnostics(campaign)).consistent()).isTrue();
    }

    private long publish(int stock) {
        return asAdmin(
                () -> {
                    var now = Instant.now();
                    var created =
                            campaigns.create(
                                    new DraftRequest(
                                            "隔离恢复",
                                            "",
                                            stock,
                                            now.minusSeconds(1),
                                            now.plusSeconds(60),
                                            now.plusSeconds(120),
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
                });
    }

    private <T> T asAdmin(Supplier<T> action) {
        long admin =
                jdbc.queryForObject("SELECT id FROM users WHERE username='admin-demo'", Long.class);
        var principal = new LoginPrincipal(admin, "admin-demo", Role.ADMIN, null);
        SecurityContextHolder.getContext()
                .setAuthentication(
                        UsernamePasswordAuthenticationToken.authenticated(
                                principal, null, List.of()));
        try {
            return action.get();
        } finally {
            SecurityContextHolder.clearContext();
        }
    }

    private long user() {
        return new SimpleJdbcInsert(jdbc)
                .withTableName("users")
                .usingColumns("username", "password_hash", "role")
                .usingGeneratedKeyColumns("id")
                .executeAndReturnKey(
                        Map.of(
                                "username",
                                UUID.randomUUID().toString(),
                                "password_hash",
                                "unused",
                                "role",
                                "USER"))
                .longValue();
    }

    private long count(String table, String filter, long campaign) {
        return jdbc.queryForObject(
                "SELECT COUNT(*) FROM " + table + " WHERE campaign_id=? AND " + filter,
                Long.class,
                campaign);
    }
}
