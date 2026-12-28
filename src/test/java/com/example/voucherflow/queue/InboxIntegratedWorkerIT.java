package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.example.voucherflow.campaign.CampaignDtos.DraftRequest;
import com.example.voucherflow.campaign.CampaignService;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.identity.LoginPrincipal;
import com.example.voucherflow.identity.model.Role;
import com.example.voucherflow.inventory.StockUnitPool;
import com.example.voucherflow.issuance.mapper.LocalIssueMapper;
import com.example.voucherflow.notification.NotificationService;
import com.example.voucherflow.queue.mapper.ClaimInboxWorkerMapper;
import com.example.voucherflow.support.MySqlIntegrationTest;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.jdbc.core.simple.SimpleJdbcInsert;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;

@Import(InboxIntegratedWorkerIT.Fixture.class)
@TestPropertySource(
        properties = {
            "voucherflow.inventory.local-buckets=2",
            "voucherflow.inventory.unit-pool-publication-enabled=true",
            "voucherflow.inventory.unit-pool-low-water=8",
            "voucherflow.inventory.unit-pool-target=16",
            "voucherflow.messaging.inbox-producer-enabled=true",
            "voucherflow.messaging.inbox-worker-enabled=true",
            "voucherflow.messaging.inbox-admission-batch-size=32",
            "voucherflow.messaging.inbox-worker-batch-size=32",
            "voucherflow.messaging.inbox-capacity-per-campaign=32",
            "voucherflow.messaging.integrated-claim-flow=true",
            "voucherflow.messaging.issue-values=true",
            "voucherflow.messaging.status-cache-enabled=true",
            "voucherflow.messaging.result-wait-enabled=true",
            "voucherflow.messaging.ticket-secret=isolated-integrated-worker-test-only-32-bytes"
        })
class InboxIntegratedWorkerIT extends MySqlIntegrationTest {
    @TestConfiguration(proxyBeanMethods = false)
    static class Fixture {
        @Bean
        @ServiceConnection(name = "redis")
        GenericContainer<?> redis() {
            return new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);
        }
    }

    @Autowired CampaignService campaigns;
    @Autowired ClaimInboxWorker worker;
    @Autowired ClaimInboxAdmission admission;
    @Autowired ClaimInboxProcessor processor;
    @Autowired ClaimInboxWorkerMapper inbox;
    @Autowired TransactionTemplate transactions;
    @MockitoSpyBean LocalIssueMapper localIssues;
    @Autowired StockUnitPool stock;
    @Autowired ClaimStatusCache cache;
    @Autowired ClaimDecisions decisions;
    @Autowired InboxWakeup wakeup;

    @Autowired
    @Qualifier("inboxSubscription")
    RedisMessageListenerContainer subscription;

    @Test
    void hotCampaignRotatesAcrossThreeSubscribersAndStillAcceptsBroadcasts(
            @Autowired StringRedisTemplate redis) throws Exception {
        worker.stop();
        boolean running = subscription.isRunning();
        var metrics = new SimpleMeterRegistry();
        var sender = new InboxWakeup(redis, metrics, 0, 0);
        var receivers = new ArrayList<>(List.of(wakeup));
        var registries = List.of(new SimpleMeterRegistry(), new SimpleMeterRegistry());
        var extra = new ArrayList<RedisMessageListenerContainer>();
        try {
            if (!running) subscription.start();
            for (var registry : registries) {
                var receiver = new InboxWakeup(redis, registry, 0, 0);
                receivers.add(receiver);
                var listener =
                        new InboxWakeup.Subscription()
                                .inboxSubscription(
                                        redis.getConnectionFactory(), receiver, registry);
                extra.add(listener);
                listener.afterPropertiesSet();
                listener.start();
            }
            var directed = metrics.get("vf.claim.inbox.worker.directed").counter();
            var delivered = new ArrayList<Integer>();
            long hot = Long.MAX_VALUE;
            for (int i = 1; i <= 6; i++) {
                sender.committed(hot, 1);
                int sent = i;
                await().atMost(Duration.ofSeconds(3))
                        .pollInterval(Duration.ofMillis(5))
                        .until(() -> directed.count() == sent);

                // 公共频道的标记排在本次定向消息之后。逐个读到标记，排除先前测试的真实活动提示。
                long marker = hot - i;
                assertThat(redis.convertAndSend(InboxWakeup.CHANNEL, Long.toString(marker)))
                        .isEqualTo(3L);
                long deadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
                for (int j = 0; j < receivers.size(); j++) {
                    Long id;
                    while ((id = receivers.get(j).awaitCampaign(deadline - System.nanoTime()))
                                    != null
                            && id != marker) {
                        if (id == hot) delivered.add(j);
                    }
                    assertThat(id).isEqualTo(marker);
                }
                assertThat(delivered).hasSize(i);
            }
            assertThat(delivered.subList(0, 3)).containsExactlyInAnyOrder(0, 1, 2);
            assertThat(delivered.subList(3, 6)).isEqualTo(delivered.subList(0, 3));
            assertThat(metrics.get("vf.claim.inbox.worker.broadcast").counter().count()).isZero();
        } finally {
            sender.stop();
            for (var receiver : receivers.subList(1, receivers.size())) receiver.stop();
            for (var listener : extra) listener.destroy();
            if (!running) subscription.stop();
            registries.forEach(SimpleMeterRegistry::close);
            metrics.close();
        }
    }

    @Test
    void scanDoesNotOfferWorkAlreadyLockedByAnotherWorker() {
        worker.stop();
        long campaign = publish();
        admission.submit(campaign, user());
        assertThat(
                        jdbc.update(
                                """
                UPDATE claim_inbox SET available_at=UTC_TIMESTAMP(3)-INTERVAL 1 SECOND
                WHERE campaign_id=? AND status='PENDING'
                """,
                                campaign))
                .isOne();
        var holder = new TransactionTemplate(transactions.getTransactionManager());
        holder.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        var scanner = new TransactionTemplate(transactions.getTransactionManager());
        scanner.setPropagationBehavior(TransactionDefinition.PROPAGATION_NOT_SUPPORTED);
        holder.executeWithoutResult(
                lock -> {
                    assertThat(inbox.lockDueBatch(campaign, 32)).isPresent();
                    scanner.executeWithoutResult(
                            read -> {
                                assertThat(inbox.dueCampaigns(16)).contains(campaign);
                                assertThat(inbox.scanCampaigns(16, ClaimInboxWorker.SCAN_GRACE_MS))
                                        .doesNotContain(campaign);
                                assertThat(processor.processRecovering(campaign, 32)).isZero();
                            });
                });
        assertThat(inbox.scanCampaigns(16, ClaimInboxWorker.SCAN_GRACE_MS)).contains(campaign);
        assertThat(processor.processRecovering(campaign, 32)).isOne();
    }

    @Test
    void scanGraceOnlyFiltersRecoveryAndDoesNotDelayDirectHints() {
        worker.stop();
        long campaign = publish();
        admission.submit(campaign, user());
        // 用宽时间差验证 SQL 过滤，不依赖本机能否在几十毫秒内完成断言。
        assertThat(inbox.scanCampaigns(16, 60_000)).doesNotContain(campaign);
        assertThat(inbox.dueCampaigns(16)).contains(campaign);
        assertThat(processor.processRecovering(campaign, 32)).isOne();
        admission.submit(campaign, user());
        assertThat(
                        jdbc.update(
                                """
                UPDATE claim_inbox SET available_at=UTC_TIMESTAMP(3)-INTERVAL 1 SECOND
                WHERE campaign_id=? AND status='PENDING'
                """,
                                campaign))
                .isOne();
        assertThat(inbox.scanCampaigns(16, ClaimInboxWorker.SCAN_GRACE_MS)).contains(campaign);
        assertThat(processor.processRecovering(campaign, 32)).isOne();
    }

    @Test
    void workersShareTheCampaignButSkipLockedPendingRows() {
        worker.stop();
        long campaign = publish();
        for (int i = 0; i < 4; i++) admission.submit(campaign, user());
        var ordered =
                jdbc.queryForList(
                        """
                SELECT user_id FROM claim_inbox WHERE campaign_id=? ORDER BY available_at,claim_id
                """,
                        Long.class,
                        campaign);
        var tx = new TransactionTemplate(transactions.getTransactionManager());
        tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        tx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        tx.executeWithoutResult(
                outer -> {
                    var first = inbox.lockDueBatch(campaign, 2).orElseThrow();
                    assertThat(first.getId()).isEqualTo(campaign);
                    assertThat(first.getPending())
                            .extracting(ClaimInboxWorkerMapper.Pending::userId)
                            .containsExactlyElementsOf(ordered.subList(0, 2));
                    tx.executeWithoutResult(
                            inner -> {
                                var second = inbox.lockDueBatch(campaign, 32).orElseThrow();
                                assertThat(second.getPending())
                                        .extracting(ClaimInboxWorkerMapper.Pending::userId)
                                        .containsExactlyElementsOf(ordered.subList(2, 4));
                            });
                    assertThatThrownBy(
                                    () ->
                                            tx.execute(
                                                    inner ->
                                                            jdbc.queryForObject(
                                                                    "SELECT id FROM campaigns WHERE id=? FOR UPDATE NOWAIT",
                                                                    Long.class,
                                                                    campaign)))
                            .isInstanceOf(DataAccessException.class)
                            .hasStackTraceContaining("NOWAIT");
                });
        inbox.pauseCampaign(campaign);
        assertThat(processor.process(campaign, 32)).isZero();
        jdbc.update(
                "UPDATE claim_inbox_pauses SET retry_at=UTC_TIMESTAMP(3) WHERE campaign_id=?",
                campaign);
        assertThat(processor.process(campaign, 32)).isEqualTo(4);
        assertThat(issuedOwners(campaign)).containsExactlyInAnyOrderElementsOf(ordered);
    }

    @Test
    void fullBatchThenLostHintsStockRefillAndLastUnitSettleExactlyOnce() throws Exception {
        worker.stop();
        long campaign = publish();
        var customers = new ArrayList<Long>();
        for (int i = 0; i < 32; i++) customers.add(user());
        for (long owner : customers.reversed()) {
            assertThat(admission.submit(campaign, owner))
                    .isEqualTo(ClaimCommand.idFor(campaign, owner));
        }
        await().atMost(Duration.ofSeconds(3))
                .until(() -> Long.valueOf(campaign).equals(wakeup.awaitCampaign(0)));
        assertThat(processor.process(Long.MAX_VALUE, 32)).isZero();
        assertThat(
                        jdbc.update(
                                "UPDATE claim_inbox_slots SET occupied=0 WHERE campaign_id=? AND slot_id=1",
                                campaign))
                .isOne();
        assertThatThrownBy(() -> processor.process(campaign, 32))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("state changed while locked");
        assertThat(
                        count(
                                "SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=? AND status='PENDING'",
                                campaign))
                .isEqualTo(32);
        assertThat(
                        count(
                                "SELECT COUNT(*) FROM claim_inbox_slots WHERE campaign_id=? AND occupied=1",
                                campaign))
                .isEqualTo(31);
        assertThat(count("SELECT COUNT(*) FROM user_vouchers WHERE campaign_id=?", campaign))
                .isZero();
        assertThat(processor.processRecovering(campaign, 32)).isEqualTo(31);
        assertThat(issuedOwners(campaign)).hasSize(31);
        long waiting =
                jdbc.queryForObject(
                        """
                SELECT user_id FROM claim_inbox WHERE campaign_id=? AND slot_id=1 AND status='PENDING'
                """,
                        Long.class,
                        campaign);
        await().atMost(Duration.ofSeconds(5))
                .until(
                        () ->
                                customers.stream()
                                        .filter(id -> id != waiting)
                                        .allMatch(
                                                id ->
                                                        cache.cachedTerminal(
                                                                        ClaimCommand.idFor(
                                                                                campaign, id),
                                                                        id)
                                                                .isPresent()));
        assertThat(cache.cachedTerminal(ClaimCommand.idFor(campaign, waiting), waiting)).isEmpty();
        assertThat(
                        jdbc.update(
                                "UPDATE claim_inbox_slots SET occupied=1 WHERE campaign_id=? AND slot_id=1",
                                campaign))
                .isOne();
        assertThat(
                        jdbc.update(
                                "UPDATE claim_inbox SET available_at=UTC_TIMESTAMP(3) WHERE campaign_id=? AND slot_id=1",
                                campaign))
                .isOne();
        assertThat(processor.processRecovering(campaign, 32)).isOne();
        assertThat(processor.process(campaign, 32)).isZero();
        assertThat(issuedOwners(campaign)).containsExactlyInAnyOrderElementsOf(customers);
        await().atMost(Duration.ofSeconds(5))
                .until(
                        () ->
                                customers.stream()
                                        .allMatch(
                                                id ->
                                                        cache.cachedTerminal(
                                                                        ClaimCommand.idFor(
                                                                                campaign, id),
                                                                        id)
                                                                .isPresent()));
        for (long owner : customers) {
            UUID claim = ClaimCommand.idFor(campaign, owner);
            assertThat(cache.cachedTerminal(claim, owner)).isEqualTo(decisions.find(claim, owner));
            assertThat(cache.cachedTerminal(claim, owner + 1)).isEmpty();
        }
        assertThat(admission.submit(campaign, customers.getFirst()))
                .isEqualTo(ClaimCommand.idFor(campaign, customers.getFirst()));

        subscription.stop();
        wakeup.awaitCampaign(0);
        var replacement = new ClaimInboxWorker(inbox, processor, Optional.of(wakeup), stock, 2, 32);
        try {
            replacement.start();
            for (int i = 0; i < 3; i++) admission.submit(campaign, user());
            await().atMost(Duration.ofSeconds(8))
                    .until(
                            () ->
                                    count(
                                                    "SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=? AND status='DONE'",
                                                    campaign)
                                            == 35);
            assertThat(
                            count(
                                    "SELECT COUNT(*) FROM stock_unit_replenishments WHERE campaign_id=?",
                                    campaign))
                    .isEqualTo(4);
            assertThat(
                            count(
                                    "SELECT COUNT(*) FROM stock_units WHERE campaign_id=? AND order_id IS NOT NULL",
                                    campaign))
                    .isEqualTo(34);
            assertThat(count("SELECT COUNT(*) FROM user_vouchers WHERE campaign_id=?", campaign))
                    .isEqualTo(34);
            assertThat(issuedOwners(campaign))
                    .hasSize(34)
                    .doesNotHaveDuplicates()
                    .containsAll(customers);
            assertThat(
                            count(
                                    "SELECT COUNT(*) FROM claim_results WHERE campaign_id=? AND rejection='OUT_OF_STOCK'",
                                    campaign))
                    .isOne();
            assertThat(
                            count(
                                    "SELECT COUNT(*) FROM claim_inbox_slots WHERE campaign_id=? AND occupied=1",
                                    campaign))
                    .isZero();
        } finally {
            replacement.stop();
        }
    }

    @Test
    void failedNotificationRollsBackTheWholeBatchAndRetryIssuesExactlyOnce() {
        worker.stop();
        long campaign = publish();
        long first = user(), middle = user(), last = user();
        for (long owner : List.of(last, first, middle)) admission.submit(campaign, owner);

        // 由数据库拒绝中间一人的通知，让实际订单、库存、券和流水写入一起回滚。
        jdbc.execute(
                "ALTER TABLE notifications ADD CONSTRAINT ck_test_notification CHECK (user_id <> "
                        + middle
                        + ")");
        try {
            assertThatThrownBy(() -> processor.processRecovering(campaign, 32))
                    .isInstanceOf(DataAccessException.class)
                    .hasStackTraceContaining("ck_test_notification");
        } finally {
            jdbc.execute("ALTER TABLE notifications DROP CHECK ck_test_notification");
        }
        assertThat(
                        count(
                                "SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=? AND status='PENDING'",
                                campaign))
                .isEqualTo(3);
        assertThat(
                        count(
                                "SELECT COUNT(*) FROM claim_inbox_slots WHERE campaign_id=? AND occupied=1",
                                campaign))
                .isEqualTo(3);
        for (String table :
                List.of("claim_results", "fulfillment_orders", "stock_ledger", "user_vouchers")) {
            assertThat(count("SELECT COUNT(*) FROM " + table + " WHERE campaign_id=?", campaign))
                    .as(table)
                    .isZero();
        }
        assertThat(
                        count(
                                "SELECT COUNT(*) FROM stock_units WHERE campaign_id=? AND order_id IS NOT NULL",
                                campaign))
                .isZero();
        assertThat(
                        jdbc.queryForObject(
                                "SELECT COUNT(*) FROM notifications WHERE user_id IN (?,?,?)",
                                Integer.class,
                                first,
                                middle,
                                last))
                .isZero();

        clearInvocations(localIssues);
        assertThat(processor.process(campaign, 1)).isOne();
        assertThat(issuedOwners(campaign)).hasSize(1);
        assertThat(processor.process(campaign, 32)).isEqualTo(2);
        assertThat(processor.process(campaign, 32)).isZero();
        verify(localIssues)
                .writeNotifications(any(), anyList(), eq(NotificationService.ISSUED_CONTENT));
        verify(localIssues)
                .writeInboxNotifications(any(), anyList(), eq(NotificationService.ISSUED_CONTENT));
        verify(localIssues, never()).issuedVouchers(anyList());
        assertThat(issuedOwners(campaign)).containsExactlyInAnyOrder(first, middle, last);
        assertThat(
                        count(
                                "SELECT COUNT(*) FROM claim_inbox_slots WHERE campaign_id=? AND occupied=1",
                                campaign))
                .isZero();
    }

    @Test
    void incompleteNotificationCountAbortsAllIssuesBeforeSlotRelease() {
        worker.stop();
        long campaign = publish();
        admission.submit(campaign, user());
        admission.submit(campaign, user());
        doReturn(1).when(localIssues).writeInboxNotifications(any(), anyList(), any());
        assertThatThrownBy(() -> processor.process(campaign, 32))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Expected 2 local issue rows, got 1");
        verify(localIssues, never()).issuedVouchers(anyList());
        assertThat(
                        count(
                                "SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=? AND status='PENDING'",
                                campaign))
                .isEqualTo(2);
        assertThat(
                        count(
                                "SELECT COUNT(*) FROM claim_inbox_slots WHERE campaign_id=? AND occupied=1",
                                campaign))
                .isEqualTo(2);
        for (String table :
                List.of("claim_results", "fulfillment_orders", "stock_ledger", "user_vouchers")) {
            assertThat(count("SELECT COUNT(*) FROM " + table + " WHERE campaign_id=?", campaign))
                    .as(table)
                    .isZero();
        }
    }

    private List<Long> issuedOwners(long campaign) {
        var owners =
                jdbc.queryForList(
                        """
                SELECT i.user_id FROM claim_inbox i
                JOIN claim_results r ON r.claim_id=i.claim_id AND r.campaign_id=i.campaign_id AND r.user_id=i.user_id
                JOIN fulfillment_orders o ON o.id=r.order_id AND o.campaign_id=i.campaign_id AND o.user_id=i.user_id
                JOIN stock_units u ON u.order_id=o.id AND u.campaign_id=o.campaign_id AND u.bucket_no=o.stock_bucket
                JOIN stock_ledger l ON l.order_id=o.id AND l.campaign_id=o.campaign_id AND l.stock_bucket=o.stock_bucket
                JOIN user_vouchers v ON v.order_id=o.id AND v.campaign_id=o.campaign_id AND v.user_id=o.user_id
                JOIN notifications n ON n.order_id=o.id AND n.user_id=o.user_id AND n.voucher_id=v.id
                WHERE i.campaign_id=? AND i.status='DONE' AND o.status='FULFILLED' AND l.entry_type='LOCAL_ISSUE'
                  AND v.status='UNUSED' AND v.store_id=? AND v.expires_at=o.expires_at
                  AND v.redemption_code REGEXP '^[0-9a-f]{32}$' AND n.channel='IN_APP' AND n.content=?
                """,
                        Long.class,
                        campaign,
                        testStoreId(),
                        NotificationService.ISSUED_CONTENT);
        assertThat(count("SELECT COUNT(*) FROM stock_ledger WHERE campaign_id=?", campaign))
                .isEqualTo(owners.size());
        return owners;
    }

    private int count(String sql, long campaign) {
        return jdbc.queryForObject(sql, Integer.class, campaign);
    }

    private long publish() {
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
                                    "联合领券",
                                    "",
                                    34,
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
}
