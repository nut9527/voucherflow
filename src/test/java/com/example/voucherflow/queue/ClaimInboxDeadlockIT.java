package com.example.voucherflow.queue;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.InboxDeadlockMonitor;
import com.example.voucherflow.campaign.CampaignDtos.DraftRequest;
import com.example.voucherflow.campaign.CampaignPolicy;
import com.example.voucherflow.campaign.CampaignService;
import com.example.voucherflow.campaign.mapper.CampaignMapper;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.identity.LoginPrincipal;
import com.example.voucherflow.identity.model.Role;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper.Admission;
import com.example.voucherflow.support.MySqlIntegrationTest;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import org.aopalliance.intercept.MethodInterceptor;
import org.junit.jupiter.api.Test;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.SimpleJdbcInsert;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.mysql.MySQLContainer;

@TestPropertySource(
        properties = {
            "voucherflow.inventory.local-buckets=1",
            "voucherflow.inventory.unit-pool-publication-enabled=true",
            "voucherflow.messaging.inbox-producer-enabled=true",
            "voucherflow.messaging.inbox-route-enabled=true",
            "voucherflow.messaging.ticket-secret=inbox-worker-test-secret-at-least-32-bytes",
            "voucherflow.messaging.inbox-capacity-per-campaign=2"
        })
class ClaimInboxDeadlockIT extends MySqlIntegrationTest {
    @Autowired MySQLContainer database;
    @Autowired CampaignService campaigns;
    @Autowired ClaimInboxAdmissionMapper inbox;
    @Autowired CampaignMapper campaignRows;
    @Autowired CampaignPolicy policy;
    @Autowired PlatformTransactionManager transactions;
    @Autowired ClaimQueueProperties config;
    @Autowired Clock clock;
    @Autowired ClaimInboxAdmission admission;
    @Autowired ClaimInboxProcessor processor;
    @Autowired ClaimDecisions decisions;

    @Test
    void realInsertVictimRetriesTheSameClaimAndWorkerReturnsBothSlots() throws Exception {
        long campaign = publish(), first = user(), second = user();
        var detector =
                new InboxDeadlockMonitor(
                        new JdbcTemplate(
                                new DriverManagerDataSource(
                                        database.getJdbcUrl(), "root", database.getPassword())));
        var firstReady = new CountDownLatch(1);
        var bothReady = new CountDownLatch(2);
        var attempts = new ConcurrentHashMap<String, Integer>();
        var slots = ConcurrentHashMap.<Integer>newKeySet();
        var victim = new AtomicReference<String>();
        var proxy = new ProxyFactory(inbox);
        proxy.addAdvice(
                (MethodInterceptor)
                        call -> {
                            if (!call.getMethod().getName().equals("insert")) return call.proceed();
                            var row = (Admission) ((List<?>) call.getArguments()[1]).getFirst();
                            if (attempts.merge(row.claimId(), 1, Integer::sum) == 1) {
                                // Only this fixture adds gap locks. The ordinary READ COMMITTED
                                // path never makes this query.
                                slots.add(row.slotId());
                                jdbc.queryForList(
                                        """
                        SELECT slot_id FROM claim_inbox FORCE INDEX (uk_claim_inbox_active_slot)
                        WHERE campaign_id=? AND active_slot_id=? FOR UPDATE
                        """,
                                        campaign,
                                        row.slotId());
                                firstReady.countDown();
                                bothReady.countDown();
                                if (!bothReady.await(2, SECONDS))
                                    throw new IllegalStateException("Missing second gap holder");
                            }
                            try {
                                return call.proceed();
                            } catch (PessimisticLockingFailureException failure) {
                                if (failure.getMostSpecificCause() instanceof SQLException sql
                                        && sql.getErrorCode() == 1213) victim.set(row.claimId());
                                throw failure;
                            }
                        });

        var tx = new TransactionTemplate(transactions);
        tx.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        tx.setTimeout(6);
        var peer =
                new ClaimInboxAdmission(
                        (ClaimInboxAdmissionMapper) proxy.getProxy(),
                        campaignRows,
                        policy,
                        tx,
                        config,
                        clock,
                        new SimpleMeterRegistry(),
                        true,
                        16,
                        5,
                        true);
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var a = clients.submit(() -> peer.submit(campaign, first));
            // The first transaction must already own its slot before the next request can join a
            // batch.
            assertThat(firstReady.await(4, SECONDS)).isTrue();
            var b = clients.submit(() -> peer.submit(campaign, second));
            assertThat(a.get(5, SECONDS)).isEqualTo(ClaimCommand.idFor(campaign, first));
            assertThat(b.get(5, SECONDS)).isEqualTo(ClaimCommand.idFor(campaign, second));
        } finally {
            peer.stop();
        }
        assertThat(slots).hasSize(2);
        assertThat(victim.get()).isNotNull();
        assertThat(attempts).containsEntry(victim.get(), 2);
        assertThat(attempts.values()).containsExactlyInAnyOrder(1, 2);
        detector.assertControlledCycle();

        assertThat(occupied(campaign)).isEqualTo(2);
        assertThat(processor.process(campaign, 24)).isEqualTo(2);
        assertThat(occupied(campaign)).isZero();
        long third = user();
        assertThat(admission.submit(campaign, third))
                .isEqualTo(ClaimCommand.idFor(campaign, third));
        assertThat(occupied(campaign)).isOne();
        assertThat(processor.process(campaign, 24)).isOne();
        assertThat(occupied(campaign)).isZero();

        for (long owner : List.of(first, second, third)) {
            var id = ClaimCommand.idFor(campaign, owner);
            assertThat(admission.submit(campaign, owner)).isEqualTo(id);
            var result = decisions.find(id, owner).orElseThrow();
            assertThat(result.status()).isEqualTo("FULFILLED");
            assertThat(
                            jdbc.queryForObject(
                                    """
                    SELECT COUNT(*) FROM fulfillment_orders o JOIN user_vouchers v ON v.order_id=o.id
                    WHERE o.campaign_id=? AND o.user_id=? AND v.campaign_id=o.campaign_id AND v.user_id=o.user_id
                      AND o.id=? AND v.id=?
                    """,
                                    Long.class,
                                    campaign,
                                    owner,
                                    result.orderId(),
                                    result.voucherId()))
                    .isOne();
        }
        assertThat(processor.process(campaign, 24)).isZero();
        for (String table :
                List.of("claim_inbox", "claim_results", "fulfillment_orders", "user_vouchers"))
            assertThat(
                            jdbc.queryForObject(
                                    "SELECT COUNT(*) FROM " + table + " WHERE campaign_id=?",
                                    Long.class,
                                    campaign))
                    .as(table)
                    .isEqualTo(3);
    }

    private long occupied(long campaign) {
        return jdbc.queryForObject(
                "SELECT COUNT(*) FROM claim_inbox_slots WHERE campaign_id=? AND occupied=1",
                Long.class,
                campaign);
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
                                    "受理死锁恢复",
                                    "",
                                    3,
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
                                    ClaimCommand.UNIT_POOL,
                                    ClaimDispatch.SQL_INBOX));
            long campaign = Long.parseLong(created.id());
            campaigns.publish(campaign);
            return campaign;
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
