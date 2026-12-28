package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.voucherflow.campaign.CampaignDtos;
import com.example.voucherflow.campaign.CampaignService;
import com.example.voucherflow.campaign.mapper.CampaignMapper;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.identity.LoginPrincipal;
import com.example.voucherflow.identity.model.Role;
import com.example.voucherflow.inventory.StockUnitPool;
import com.example.voucherflow.queue.ClaimCommand;
import com.example.voucherflow.queue.ClaimDecisions;
import com.example.voucherflow.reconciliation.LocalReconciliationService;
import com.example.voucherflow.redemption.VoucherOwnerKey;
import com.example.voucherflow.redemption.VoucherQueryService;
import com.example.voucherflow.support.MySqlIntegrationTest;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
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
            "voucherflow.inventory.local-buckets=1",
            "voucherflow.inventory.unit-pool-publication-enabled=true",
            "voucherflow.messaging.counter-route-enabled=true",
            "voucherflow.messaging.unit-pool-route-enabled=true",
            "voucherflow.messaging.inbox-route-enabled=true",
            "voucherflow.inventory.unit-pool-low-water=2",
            "voucherflow.inventory.unit-pool-target=4",
            "voucherflow.messaging.inbox-capacity-per-campaign=3"
        })
class StockUnitPoolIT extends MySqlIntegrationTest {
    @Autowired private CampaignService campaigns;
    @Autowired private CampaignMapper campaignRows;
    @Autowired private StockUnitPool pool;
    @Autowired private ClaimDecisions claims;
    @Autowired private LocalReconciliationService reconciliation;
    @Autowired private VoucherQueryService vouchers;
    @Autowired private TransactionTemplate tx;

    @Test
    void publicationPreparesBoundedUnownedStockAndReplenishmentRollsBackAndReplays() {
        long campaignId = publish(12);
        assertThat(
                        scalar(
                                "SELECT COUNT(*) FROM stock_units WHERE campaign_id=? AND order_id IS NULL",
                                campaignId))
                .isEqualTo(4);
        assertThat(
                        scalar(
                                "SELECT remaining_quota FROM stock_unit_quotas WHERE campaign_id=?",
                                campaignId))
                .isEqualTo(8);
        assertThat(
                        scalar(
                                "SELECT COUNT(*) FROM fulfillment_orders WHERE campaign_id=?",
                                campaignId))
                .isZero();
        assertThat(scalar("SELECT COUNT(*) FROM user_vouchers WHERE campaign_id=?", campaignId))
                .isZero();
        assertThat(scalar("SELECT COUNT(*) FROM claim_results WHERE campaign_id=?", campaignId))
                .isZero();
        assertThat(scalar("SELECT COUNT(*) FROM claim_inbox_slots WHERE campaign_id=?", campaignId))
                .isZero();
        assertThat(reconciliation.inspect(campaignId).consistent()).isTrue();

        issueThree(campaignId);
        UUID batchId = UUID.randomUUID();
        tx.executeWithoutResult(
                status -> {
                    assertThat(pool.replenish(campaignId, 0, batchId)).isEqualTo(3);
                    status.setRollbackOnly();
                });
        assertThat(
                        scalar(
                                "SELECT remaining_quota FROM stock_unit_quotas WHERE campaign_id=?",
                                campaignId))
                .isEqualTo(8);
        assertThat(pool.replenish(campaignId, 0, batchId)).isEqualTo(3);
        issueThree(campaignId);
        assertThat(pool.replenish(campaignId, 0, batchId)).isZero();
        assertThat(pool.replenish(campaignId, 0, UUID.randomUUID())).isEqualTo(3);
        var stats = reconciliation.inspect(campaignId);
        assertThat(stats.consistent()).as("%s", stats).isTrue();
        assertThat(stats.availableStock()).isEqualTo(6);
        assertThat(stats.issuedStock()).isEqualTo(6);
    }

    @Test
    void unconfiguredQueuedCampaignKeepsTheCountedBrokerRoute() {
        authenticateAdmin();
        try {
            long id = Long.parseLong(campaigns.create(queuedDraft(5, null, null)).id());
            assertThat(campaigns.adminDetail(id).claimRouteIssue()).isNull();
            var published = campaigns.publish(id);
            assertThat(published.claimEngineVersion()).isEqualTo(1);
            assertThat(published.claimDispatch()).isEqualTo(ClaimDispatch.BROKER);
            assertThat(scalar("SELECT COUNT(*) FROM claim_inbox_slots WHERE campaign_id=?", id))
                    .isZero();
        } finally {
            SecurityContextHolder.clearContext();
        }
    }

    @Test
    void sqlInboxPublicationReservesSlotsAndFixesTheDispatchRoute() {
        authenticateAdmin();
        try {
            assertThatThrownBy(() -> campaigns.create(queuedDraft(5, 1, ClaimDispatch.SQL_INBOX)))
                    .isInstanceOfSatisfying(
                            BusinessException.class,
                            ex -> assertThat(ex.code()).isEqualTo(ErrorCode.VALIDATION_ERROR));
            long id =
                    Long.parseLong(
                            campaigns.create(queuedDraft(5, 2, ClaimDispatch.SQL_INBOX)).id());
            assertThat(campaigns.update(id, queuedDraft(6, null, null)).claimDispatch())
                    .isEqualTo(ClaimDispatch.SQL_INBOX);
            assertThat(scalar("SELECT COUNT(*) FROM claim_inbox_slots WHERE campaign_id=?", id))
                    .isZero();

            var published = campaigns.publish(id);
            assertThat(published.claimDispatch()).isEqualTo(ClaimDispatch.SQL_INBOX);
            assertThat(campaigns.publish(id)).isEqualTo(published);
            assertThat(campaigns.publicDetail(id).claimDispatch())
                    .isEqualTo(ClaimDispatch.SQL_INBOX);
            assertThat(
                            jdbc.queryForList(
                                    """
                    SELECT slot_id FROM claim_inbox_slots WHERE campaign_id=? AND occupied=FALSE ORDER BY slot_id
                    """,
                                    Integer.class,
                                    id))
                    .containsExactly(1, 2, 3);
            assertThatThrownBy(() -> campaigns.update(id, queuedDraft(6, 2, ClaimDispatch.BROKER)))
                    .isInstanceOfSatisfying(
                            BusinessException.class,
                            ex ->
                                    assertThat(ex.code())
                                            .isEqualTo(ErrorCode.INVALID_CAMPAIGN_STATE));
        } finally {
            SecurityContextHolder.clearContext();
        }
    }

    @Test
    void lockedLastUnitLooksTemporarilyEmptyButStillHasStock() throws Exception {
        long campaignId = publish(1);
        CountDownLatch locked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var holder =
                    threads.submit(
                            () ->
                                    tx.executeWithoutResult(
                                            status -> {
                                                var campaign =
                                                        campaignRows
                                                                .shareById(campaignId)
                                                                .orElseThrow();
                                                assertThat(pool.tryAcquire(campaign, 0, 1))
                                                        .hasSize(1);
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
                tx.executeWithoutResult(
                        status -> {
                            var campaign = campaignRows.shareById(campaignId).orElseThrow();
                            assertThat(pool.tryAcquire(campaign, 0, 1)).isEmpty();
                            assertThat(pool.hasRemaining(campaignId)).isTrue();
                        });
            } finally {
                release.countDown();
            }
            holder.get(5, TimeUnit.SECONDS);
        }
        tx.executeWithoutResult(
                status -> {
                    var campaign = pool.lockForSellout(campaignId).orElseThrow();
                    assertThat(pool.hasRemaining(campaignId)).isTrue();
                    assertThat(pool.tryAcquire(campaign, 0, 1)).hasSize(1);
                });
    }

    @Test
    void batchedDetailRequiresTheUserAndVoucherToMatchAsAPair() {
        long campaignId = publish(5);
        issueThree(campaignId);
        var owners =
                jdbc.query(
                        "SELECT id,user_id FROM user_vouchers WHERE campaign_id=? ORDER BY id LIMIT 2",
                        (row, index) ->
                                new VoucherOwnerKey(row.getLong("id"), row.getLong("user_id")),
                        campaignId);
        var first = owners.getFirst();
        var second = owners.getLast();
        var wrongFirst = new VoucherOwnerKey(first.voucherId(), second.userId());
        var wrongSecond = new VoucherOwnerKey(second.voucherId(), first.userId());

        assertThat(vouchers.ownedDetailsForUsers(List.of(wrongFirst, wrongSecond))).isEmpty();
        assertThat(vouchers.ownedDetailsForUsers(List.of(first, wrongFirst, second)))
                .containsOnlyKeys(first, second)
                .containsEntry(
                        first, vouchers.ownedDetailForUser(first.voucherId(), first.userId()))
                .containsEntry(
                        second, vouchers.ownedDetailForUser(second.voucherId(), second.userId()));
    }

    private long publish(int stock) {
        authenticateAdmin();
        try {
            long campaignId = Long.parseLong(campaigns.create(queuedDraft(stock, 2, null)).id());
            var published = campaigns.publish(campaignId);
            assertThat(published.claimRouteIssue()).isNull();
            assertThat(published.claimEngineVersion()).isEqualTo(2);
            assertThat(published.claimDispatch()).isEqualTo(ClaimDispatch.BROKER);
            assertThat(published.availableStock()).isEqualTo(stock);
            assertThat(campaigns.publish(campaignId)).isEqualTo(published);
            return campaignId;
        } finally {
            SecurityContextHolder.clearContext();
        }
    }

    private void authenticateAdmin() {
        long admin =
                jdbc.queryForObject("SELECT id FROM users WHERE username='admin-demo'", Long.class);
        var principal = new LoginPrincipal(admin, "admin-demo", Role.ADMIN, null);
        SecurityContextHolder.getContext()
                .setAuthentication(
                        UsernamePasswordAuthenticationToken.authenticated(
                                principal, null, List.of()));
    }

    private CampaignDtos.DraftRequest queuedDraft(
            int stock, Integer engine, ClaimDispatch dispatch) {
        var now = Instant.now();
        return new CampaignDtos.DraftRequest(
                "库存池测试",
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
                engine,
                dispatch);
    }

    private void issueThree(long campaignId) {
        for (int i = 0; i < 3; i++) {
            long user =
                    new SimpleJdbcInsert(jdbc)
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
            claims.process(
                    new ClaimCommand(campaignId, user, Instant.now(), ClaimCommand.UNIT_POOL));
        }
    }

    private long scalar(String sql, long campaignId) {
        return jdbc.queryForObject(sql, Long.class, campaignId);
    }
}
