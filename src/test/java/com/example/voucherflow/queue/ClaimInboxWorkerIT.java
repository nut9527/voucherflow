package com.example.voucherflow.queue;

import static java.util.concurrent.TimeUnit.SECONDS;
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
import com.example.voucherflow.support.MySqlIntegrationTest;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.SimpleJdbcInsert;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.support.TransactionTemplate;

@TestPropertySource(properties = {
    "voucherflow.inventory.local-buckets=1",
    "voucherflow.inventory.unit-pool-publication-enabled=true",
    "voucherflow.messaging.inbox-producer-enabled=true",
    "voucherflow.messaging.ticket-secret=inbox-worker-test-secret-at-least-32-bytes",
    "voucherflow.messaging.inbox-capacity-per-campaign=2"
})
class ClaimInboxWorkerIT extends MySqlIntegrationTest {
    @Autowired private CampaignService campaigns;
    @Autowired private ClaimInboxAdmission admission;
    @Autowired private ClaimInboxProcessor processor;
    @Autowired private ClaimDecisions decisions;
    @Autowired private TransactionTemplate transaction;

    @Test
    void committedPendingIsOwnerVisibleAndLastUnitSettlesExactlyOneVoucher() {
        long campaign = publish(1);
        long first = user();
        long second = user();
        UUID firstClaim = admission.submit(campaign, first);
        UUID secondClaim = admission.submit(campaign, second);
        assertThat(decisions.find(firstClaim, first)).get().extracting(ClaimDecisions.Result::status).isEqualTo("QUEUED");
        assertThat(decisions.find(firstClaim, second)).isEmpty();
        assertThat(count("claim_inbox_slots", "occupied=1", campaign)).isEqualTo(2);
        var routedToBroker = new ClaimCommand(campaign, first, Instant.now(), ClaimCommand.UNIT_POOL);
        assertThatThrownBy(() -> decisions.process(routedToBroker)).isInstanceOf(IllegalStateException.class);
        assertThat(count("claim_results", "1=1", campaign)).isZero();

        assertThat(processor.process(campaign, 24)).isOne();
        await().atMost(Duration.ofSeconds(3)).until(() -> processor.process(campaign, 24) == 1);

        var results = List.of(decisions.find(firstClaim, first).orElseThrow(),
                decisions.find(secondClaim, second).orElseThrow());
        assertThat(results).extracting(ClaimDecisions.Result::status).containsExactlyInAnyOrder("FULFILLED", "REJECTED");
        assertThat(results).filteredOn(result -> "REJECTED".equals(result.status()))
                .extracting(ClaimDecisions.Result::reason).containsExactly("OUT_OF_STOCK");
        assertThat(count("user_vouchers", "1=1", campaign)).isOne();
        assertThat(count("claim_inbox", "status='DONE'", campaign)).isEqualTo(2);
        assertThat(count("claim_inbox_slots", "occupied=1", campaign)).isZero();
        assertThat(admission.submit(campaign, first)).isEqualTo(firstClaim);
    }

    @Test
    void slotReleaseFailureRollsBackBusinessWritesAndCanBeRetried() {
        long campaign = publish(2);
        long owner = user();
        UUID claim = admission.submit(campaign, owner);
        assertThat(jdbc.update("UPDATE claim_inbox_slots SET occupied=0 WHERE campaign_id=? AND occupied=1", campaign))
                .isOne();

        assertThatThrownBy(() -> processor.process(campaign, 24)).isInstanceOf(IllegalStateException.class);
        assertThat(count("claim_results", "1=1", campaign)).isZero();
        assertThat(count("fulfillment_orders", "1=1", campaign)).isZero();
        assertThat(count("user_vouchers", "1=1", campaign)).isZero();
        assertThat(count("claim_inbox", "status='PENDING'", campaign)).isOne();

        assertThat(jdbc.update("""
                UPDATE claim_inbox_slots s JOIN claim_inbox i ON i.campaign_id=s.campaign_id AND i.slot_id=s.slot_id
                SET s.occupied=1 WHERE i.claim_id=?
                """, claim.toString())).isOne();
        assertThat(processor.process(campaign, 24)).isOne();
        assertThat(decisions.find(claim, owner)).get().extracting(ClaimDecisions.Result::status).isEqualTo("FULFILLED");
        assertThat(count("user_vouchers", "1=1", campaign)).isOne();
        assertThat(count("claim_inbox_slots", "occupied=1", campaign)).isZero();
    }

    @Test
    void workerSkipsLockedClaimAndSettlesTheOther() throws Exception {
        long campaign = publish(2);
        long first = user();
        long second = user();
        UUID firstClaim = admission.submit(campaign, first);
        UUID secondClaim = admission.submit(campaign, second);
        var locked = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var holder = threads.submit(() -> transaction.executeWithoutResult(status -> {
                jdbc.queryForObject("SELECT claim_id FROM claim_inbox WHERE claim_id=? FOR UPDATE", String.class,
                        firstClaim.toString());
                locked.countDown();
                try {
                    assertThat(release.await(5, SECONDS)).isTrue();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
            }));
            try {
                assertThat(locked.await(5, SECONDS)).isTrue();
                assertThat(processor.process(campaign, 24)).isOne();
                assertThat(decisions.find(firstClaim, first)).get().extracting(ClaimDecisions.Result::status)
                        .isEqualTo("QUEUED");
                assertThat(decisions.find(secondClaim, second)).get().extracting(ClaimDecisions.Result::status)
                        .isEqualTo("FULFILLED");
            } finally {
                release.countDown();
            }
            holder.get(5, SECONDS);
        }
        assertThat(processor.process(campaign, 24)).isOne();
        assertThat(count("user_vouchers", "1=1", campaign)).isEqualTo(2);
    }

    @Test
    void disabledCampaignFinalizesAcceptedItemsAndReturnsTheirSlots() {
        long campaign = publish(2);
        long owner = user();
        UUID claim = admission.submit(campaign, owner);
        asAdmin(() -> campaigns.disable(campaign));
        assertThat(processor.process(campaign, 24)).isOne();
        assertThat(decisions.find(claim, owner)).get().extracting(ClaimDecisions.Result::reason)
                .isEqualTo("CAMPAIGN_DISABLED");
        assertThat(count("user_vouchers", "1=1", campaign)).isZero();
        assertThat(count("claim_inbox_slots", "occupied=1", campaign)).isZero();
    }

    private long publish(int stock) {
        return asAdmin(() -> {
            var now = Instant.now();
            var created = campaigns.create(new DraftRequest("持久领券", "", stock, now.minusSeconds(1),
                    now.plusSeconds(60), now.plusSeconds(120), FulfillmentMode.LOCAL, null, null, null,
                    testStoreId(), "饮品", "到店兑换", ClaimMode.QUEUED, 2, ClaimDispatch.SQL_INBOX));
            long id = Long.parseLong(created.id());
            campaigns.publish(id);
            return id;
        });
    }

    private <T> T asAdmin(Supplier<T> action) {
        long admin = jdbc.queryForObject("SELECT id FROM users WHERE username='admin-demo'", Long.class);
        var principal = new LoginPrincipal(admin, "admin-demo", Role.ADMIN, null);
        SecurityContextHolder.getContext().setAuthentication(
                UsernamePasswordAuthenticationToken.authenticated(principal, null, List.of()));
        try {
            return action.get();
        } finally {
            SecurityContextHolder.clearContext();
        }
    }

    private long user() {
        return new SimpleJdbcInsert(jdbc).withTableName("users").usingColumns("username", "password_hash", "role")
                .usingGeneratedKeyColumns("id")
                .executeAndReturnKey(Map.of("username", UUID.randomUUID().toString(), "password_hash", "unused", "role", "USER"))
                .longValue();
    }

    private long count(String table, String filter, long campaign) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM " + table + " WHERE campaign_id=? AND " + filter,
                Long.class, campaign);
    }
}
