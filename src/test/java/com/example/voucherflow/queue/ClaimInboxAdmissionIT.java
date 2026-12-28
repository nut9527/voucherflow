package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.voucherflow.campaign.CampaignDtos.DraftRequest;
import com.example.voucherflow.campaign.CampaignPolicy;
import com.example.voucherflow.campaign.CampaignService;
import com.example.voucherflow.campaign.mapper.CampaignMapper;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.identity.LoginPrincipal;
import com.example.voucherflow.identity.model.Role;
import com.example.voucherflow.protection.AdmissionException;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper;
import com.example.voucherflow.support.MySqlIntegrationTest;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.SimpleJdbcInsert;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.support.TransactionTemplate;

@TestPropertySource(
        properties = {
            "voucherflow.messaging.inbox-producer-enabled=true",
            "voucherflow.messaging.inbox-route-enabled=true",
            "voucherflow.messaging.ticket-secret=inbox-admission-test-secret-at-least-32-bytes",
            "voucherflow.messaging.inbox-capacity-per-campaign=2",
            "voucherflow.inventory.unit-pool-publication-enabled=true"
        })
class ClaimInboxAdmissionIT extends MySqlIntegrationTest {
    @Autowired private CampaignService campaigns;
    @Autowired private ClaimInboxAdmission admission;
    @Autowired private ClaimInboxAdmissionMapper inbox;
    @Autowired private CampaignMapper campaignRows;
    @Autowired private CampaignPolicy policy;
    @Autowired private TransactionTemplate tx;
    @Autowired private ClaimQueueProperties config;
    @Autowired private Clock clock;
    @Autowired private MeterRegistry metrics;

    @Test
    void integratedAdmissionOnlyIssuesReceiptsForTheTwoAvailableSlots() throws Exception {
        long campaign = publish();
        var users = new ArrayList<Long>();
        for (int i = 0; i < 33; i++) users.add(user());
        var peer =
                new ClaimInboxAdmission(
                        inbox,
                        campaignRows,
                        policy,
                        tx.getTransactionManager(),
                        config,
                        clock,
                        new SimpleMeterRegistry(),
                        true,
                        32,
                        5,
                        true,
                        true);
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var start = new CountDownLatch(1);
            var receipts = new ArrayList<Future<UUID>>();
            for (long owner : users) {
                receipts.add(
                        clients.submit(
                                () -> {
                                    start.await();
                                    try {
                                        return peer.submit(campaign, owner);
                                    } catch (AdmissionException limit) {
                                        assertThat(limit.scope()).isEqualTo("slots_unavailable");
                                        return null;
                                    }
                                }));
            }
            start.countDown();
            var accepted = new ArrayList<Long>();
            for (int index = 0; index < users.size(); index++) {
                UUID receipt = receipts.get(index).get(5, TimeUnit.SECONDS);
                if (receipt == null) continue;
                long owner = users.get(index);
                assertThat(receipt).isEqualTo(ClaimCommand.idFor(campaign, owner));
                accepted.add(owner);
            }
            assertThat(accepted).hasSize(2);
            for (long owner : accepted) {
                assertThat(peer.submit(campaign, owner))
                        .isEqualTo(ClaimCommand.idFor(campaign, owner));
            }
            assertThat(inbox.existing(campaign, users))
                    .extracting(ClaimInboxAdmissionMapper.Existing::userId)
                    .containsExactlyInAnyOrderElementsOf(accepted);
            assertThat(occupied(campaign)).isEqualTo(2);
        } finally {
            peer.stop();
        }
    }

    @Test
    void integratedProbeScopesReceiptsToTheRequestedUsersAndCampaignAndReplaysAfterDisable() {
        long campaign = publish(), other = publish();
        long owner = user(), newcomer = user();
        var meters = new SimpleMeterRegistry();
        var peer =
                new ClaimInboxAdmission(
                        inbox,
                        campaignRows,
                        policy,
                        tx.getTransactionManager(),
                        config,
                        clock,
                        meters,
                        true,
                        32,
                        5,
                        true,
                        true);
        try {
            var receipt = peer.submit(campaign, owner);
            assertThat(receipt).isEqualTo(ClaimCommand.idFor(campaign, owner));
            tx.executeWithoutResult(
                    status -> {
                        assertThat(
                                        campaignRows
                                                .shareForInbox(campaign, List.of(newcomer, owner))
                                                .orElseThrow()
                                                .receiptExists())
                                .isTrue();
                        assertThat(
                                        campaignRows
                                                .shareForInbox(campaign, List.of(newcomer))
                                                .orElseThrow()
                                                .receiptExists())
                                .isFalse();
                        assertThat(
                                        campaignRows
                                                .shareForInbox(other, List.of(owner))
                                                .orElseThrow()
                                                .receiptExists())
                                .isFalse();
                    });
            jdbc.update("UPDATE campaigns SET status='DISABLED' WHERE id=?", campaign);
            assertThat(peer.submit(campaign, owner)).isEqualTo(receipt);
            assertThatThrownBy(() -> peer.submit(campaign, newcomer))
                    .isInstanceOfSatisfying(
                            BusinessException.class,
                            error ->
                                    assertThat(error.code())
                                            .isEqualTo(ErrorCode.CAMPAIGN_DISABLED));
            assertThat(occupied(campaign)).isOne();
            assertThat(meters.get("vf.claim.inbox.admission.combined").counter().count())
                    .isEqualTo(3);
            assertThat(meters.get("vf.claim.inbox.admission.fresh").counter().count()).isEqualTo(2);
        } finally {
            peer.stop();
        }
    }

    @Test
    void batchedRecoverySeesOnlyCommittedReceiptsAndReplaysWithoutTakingAnotherSlot() {
        long campaign = publish();
        long owner = user();
        long other = user();
        var id = ClaimCommand.idFor(campaign, owner);
        var peer =
                new ClaimInboxAdmission(
                        inbox,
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
        try {
            tx.executeWithoutResult(
                    status -> {
                        var slots = inbox.lockFreeSlots(campaign, 1);
                        assertThat(inbox.occupySlots(campaign, slots)).isOne();
                        var row =
                                new ClaimInboxAdmissionMapper.Admission(
                                        owner, id.toString(), slots.getFirst());
                        assertThat(inbox.insert(campaign, List.of(row))).isOne();
                        // The separate lookup must not see an uncommitted insert on the caller's
                        // connection.
                        assertThat(peer.previouslyAccepted(campaign, owner)).isFalse();
                    });
            assertThat(peer.previouslyAccepted(campaign, owner)).isTrue();
            assertThat(peer.previouslyAccepted(campaign, other)).isFalse();
            assertThat(peer.previouslyAccepted(campaign + 1, owner)).isFalse();
            assertThat(peer.submit(campaign, owner)).isEqualTo(id);
            assertThat(count("SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=?", campaign))
                    .isOne();
            assertThat(occupied(campaign)).isOne();
        } finally {
            peer.stop();
        }
    }

    @Test
    void racingIngressReplicasReuseOneDurableRowAndOneSlot() throws Exception {
        long campaign = publish();
        long user = user();
        var peer =
                new ClaimInboxAdmission(
                        inbox,
                        campaignRows,
                        policy,
                        tx.getTransactionManager(),
                        config,
                        clock,
                        new SimpleMeterRegistry(),
                        true,
                        16,
                        5);
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var start = new CountDownLatch(1);
            var first =
                    clients.submit(
                            () -> {
                                start.await();
                                return admission.submit(campaign, user);
                            });
            var second =
                    clients.submit(
                            () -> {
                                start.await();
                                return peer.submit(campaign, user);
                            });
            start.countDown();
            assertThat(first.get(5, TimeUnit.SECONDS))
                    .isEqualTo(ClaimCommand.idFor(campaign, user));
            assertThat(second.get(5, TimeUnit.SECONDS))
                    .isEqualTo(ClaimCommand.idFor(campaign, user));
            assertThat(count("SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=?", campaign))
                    .isOne();
            assertThat(occupied(campaign)).isOne();
        } finally {
            peer.stop();
        }
    }

    @Test
    void skipsLockedCapacityAndReplaysExistingReceiptsEvenAfterTheCampaignCloses()
            throws Exception {
        var rejected =
                metrics.get("vf.claim.inbox.admission.rejected")
                        .tag("reason", "slots_unavailable")
                        .counter();
        double before = rejected.count();
        long campaign = publish();
        long firstUser = user();
        long secondUser = user();
        long thirdUser = user();
        var locked = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var holder =
                    clients.submit(
                            () ->
                                    tx.executeWithoutResult(
                                            status -> {
                                                assertThat(inbox.lockFreeSlots(campaign, 1))
                                                        .containsExactly(1);
                                                locked.countDown();
                                                try {
                                                    assertThat(release.await(5, TimeUnit.SECONDS))
                                                            .isTrue();
                                                } catch (InterruptedException ex) {
                                                    Thread.currentThread().interrupt();
                                                    throw new AssertionError(ex);
                                                }
                                            }));
            try {
                assertThat(locked.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(admission.submit(campaign, firstUser))
                        .isEqualTo(ClaimCommand.idFor(campaign, firstUser));
                assertThat(
                                jdbc.queryForObject(
                                        "SELECT slot_id FROM claim_inbox WHERE campaign_id=?",
                                        Integer.class,
                                        campaign))
                        .isEqualTo(2);
                assertThatThrownBy(() -> admission.submit(campaign, secondUser))
                        .isInstanceOfSatisfying(
                                AdmissionException.class,
                                error -> assertThat(error.status()).isEqualTo(429));
                assertThat(rejected.count()).isEqualTo(before + 1);
            } finally {
                release.countDown();
            }
            holder.get(5, TimeUnit.SECONDS);
        }
        assertThat(admission.submit(campaign, secondUser))
                .isEqualTo(ClaimCommand.idFor(campaign, secondUser));
        assertThat(occupied(campaign)).isEqualTo(2);
        jdbc.update("UPDATE campaigns SET status='DISABLED' WHERE id=?", campaign);
        assertThat(admission.previouslyAccepted(campaign, firstUser)).isTrue();
        assertThat(admission.submit(campaign, firstUser))
                .isEqualTo(ClaimCommand.idFor(campaign, firstUser));
        assertThatThrownBy(() -> admission.submit(campaign, thirdUser))
                .isInstanceOfSatisfying(
                        BusinessException.class,
                        error -> assertThat(error.code()).isEqualTo(ErrorCode.CAMPAIGN_DISABLED));
        assertThat(occupied(campaign)).isEqualTo(2);
        assertThat(rejected.count()).isEqualTo(before + 1);
    }

    // 默认校验两条路径在同一批数据上的结果。手动对照时只计 Mapper 耗时，不断言时延。
    @Test
    void compareInboxLookups() {
        long campaign = publish();
        int slot =
                jdbc.queryForObject(
                        "SELECT MIN(slot_id) FROM claim_inbox_slots WHERE campaign_id=?",
                        Integer.class,
                        campaign);
        int rows =
                jdbc.update(
                        """
                INSERT INTO claim_inbox(claim_id,campaign_id,user_id,slot_id,accepted_at,status,available_at)
                WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<100)
                SELECT UUID(), ?, 100*(a.n-1)+b.n, ?, UTC_TIMESTAMP(3),'DONE',UTC_TIMESTAMP(3)
                FROM seq a CROSS JOIN seq b
                """,
                        campaign,
                        slot);
        assertThat(rows).isEqualTo(10_000);
        boolean benchmark = Boolean.getBoolean("vf.bench.inboxLookups");
        for (boolean mixed : List.of(false, true)) {
            for (int i = 0; i < (benchmark ? 100 : 1); i++) {
                measureLookup(campaign, mixed, false, i);
                measureLookup(campaign, mixed, true, i);
            }
            if (!benchmark) continue;
            for (char path : "ABBABAAB".toCharArray()) {
                long[] ns = new long[250];
                for (int i = 0; i < ns.length; i++)
                    ns[i] = measureLookup(campaign, mixed, path == 'B', i);
                java.util.Arrays.sort(ns);
                System.out.printf(
                        "VF_LOOKUP mixed=%s path=%s n=%d p50Ns=%d p95Ns=%d%n",
                        mixed, path, ns.length, ns[124], ns[237]);
            }
        }
    }

    private long measureLookup(long campaign, boolean mixed, boolean combined, int i) {
        long next = 10_001L + 4L * i;
        var ids = List.of(mixed ? 1L + i : next, next + 1, next + 2, next + 3);
        return tx.execute(
                status -> {
                    long start = System.nanoTime();
                    int matches;
                    if (combined) {
                        var lookup = campaignRows.shareForInbox(campaign, ids).orElseThrow();
                        matches = lookup.receiptExists() ? inbox.existing(campaign, ids).size() : 0;
                    } else {
                        matches = inbox.existing(campaign, ids).size();
                        campaignRows.shareById(campaign).orElseThrow();
                    }
                    long elapsed = System.nanoTime() - start;
                    assertThat(matches).isEqualTo(mixed ? 1 : 0);
                    return elapsed;
                });
    }

    private long publish() {
        long admin =
                jdbc.queryForObject("SELECT id FROM users WHERE username='admin-demo'", Long.class);
        var principal = new LoginPrincipal(admin, "admin-demo", Role.ADMIN, null);
        SecurityContextHolder.getContext()
                .setAuthentication(
                        UsernamePasswordAuthenticationToken.authenticated(
                                principal, null, principal.getAuthorities()));
        try {
            var now = Instant.now();
            long campaign =
                    Long.parseLong(
                            campaigns
                                    .create(
                                            new DraftRequest(
                                                    "SQL 待办受理测试",
                                                    "",
                                                    8,
                                                    now.minusSeconds(30),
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
                                                    ClaimDispatch.SQL_INBOX))
                                    .id());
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

    private long occupied(long campaign) {
        return count(
                "SELECT COUNT(*) FROM claim_inbox_slots WHERE campaign_id=? AND occupied",
                campaign);
    }

    private long count(String sql, long campaign) {
        return jdbc.queryForObject(sql, Long.class, campaign);
    }
}
