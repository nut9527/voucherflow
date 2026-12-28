package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.queue.BrokerClaimAdmissions.Action;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper.Existing;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.example.voucherflow.support.SessionApi;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/** 只有 MySQL 和 HTTP。真实 Broker 投递、Redis 拒写和死信由 BrokerRecoveryCheck 覆盖。 */
class BrokerClaimAdmissionsIT extends MySqlIntegrationTest {
    @Autowired private BrokerClaimAdmissions admissions;
    @Autowired private ClaimDecisions decisions;

    @Test
    void batchLookupReturnsOnlyConfirmedReceiptsForRequestedCampaignAndUsers() {
        long campaign = 804007;
        var now = Instant.now();
        var first = new ClaimCommand(campaign, 1, now);
        var last = new ClaimCommand(campaign, 64, now, ClaimCommand.UNIT_POOL);
        var pending = new ClaimCommand(campaign, 2, now);
        assertThat(admissions.begin(pending, UUID.randomUUID())).isEqualTo(Action.SEND);
        for (var command :
                List.of(
                        first,
                        last,
                        new ClaimCommand(campaign, 65, now),
                        new ClaimCommand(campaign + 1, 1, now),
                        new ClaimCommand(campaign + 1, 3, now))) {
            assertThat(admissions.begin(command, UUID.randomUUID())).isEqualTo(Action.SEND);
            admissions.confirm(command.claimId());
        }
        var users = LongStream.rangeClosed(1, 64).boxed().toList();
        assertThat(admissions.confirmedForCampaign(campaign, users))
                .containsExactlyInAnyOrder(
                        new Existing(first.userId(), first.claimId().toString()),
                        new Existing(last.userId(), last.claimId().toString()));
        // 分别是尚在发送、仅另一活动已确认、从未提交。
        assertThat(admissions.confirmedForCampaign(campaign, List.of(2L, 3L, 4L))).isEmpty();
    }

    @Test
    void intentIsNotAcceptanceAndOnlyOneConcurrentAttemptMaySend() throws Exception {
        long owner =
                jdbc.queryForObject("SELECT id FROM users WHERE username='user-demo'", Long.class);
        var command = new ClaimCommand(804001, owner, Instant.now());
        var id = command.claimId();
        var start = new CountDownLatch(1);
        Callable<String> enter =
                () -> {
                    start.await();
                    try {
                        return admissions.begin(command, UUID.randomUUID()).name();
                    } catch (BusinessException e) {
                        return e.code().name();
                    }
                };
        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(enter);
            var other = pool.submit(enter);
            start.countDown();
            assertThat(
                            java.util.List.of(
                                    first.get(15, TimeUnit.SECONDS),
                                    other.get(15, TimeUnit.SECONDS)))
                    .containsExactlyInAnyOrder("SEND", "RESULT_UNKNOWN");
        }
        assertThat(admissions.confirmed(id)).isFalse();
        assertThat(decisions.find(id, owner)).isEmpty();
        var base = "http://127.0.0.1:" + port;
        var admin = new SessionApi(base, "admin-demo", "test-only-Admin-123");
        var customer = new SessionApi(base, "user-demo", "test-only-User-123");
        var trace = "/api/admin/claims/" + id;
        var recover = "/api/me/claims/by-campaign/" + command.campaignId();
        customer.call("GET", recover, null, 404);
        admin.call("GET", trace, null, 404);
        var pending = admin.call("GET", trace + "?includeUnconfirmed=true", null, 200);
        assertThat(pending.path("status").asString()).isEqualTo("UNCONFIRMED");
        assertThat(pending.path("reason").asString()).isEqualTo("BROKER_CONFIRMATION_PENDING");

        admissions.confirm(id);
        var stamp = confirmedAt(id);
        assertThat(stamp).isNotNull();
        jdbc.queryForObject("SELECT SLEEP(0.01)", Integer.class);
        admissions.confirm(id);
        assertThat(confirmedAt(id)).isEqualTo(stamp);
        assertThat(admissions.begin(command, UUID.randomUUID())).isEqualTo(Action.CONFIRMED);
        assertThat(customer.call("GET", recover, null, 200).path("status").asString())
                .isEqualTo("QUEUED");
        assertThat(admin.call("GET", trace, null, 200).path("status").asString())
                .isEqualTo("QUEUED");
        assertThat(decisions.find(id, owner + 1)).isEmpty();
    }

    @Test
    void expiredAndReleasedAttemptsCanBeRetriedWithoutOldSendersUnlockingSuccessors() {
        var command = new ClaimCommand(804002, 995, Instant.now(), ClaimCommand.UNIT_POOL);
        var id = command.claimId();
        var first = UUID.randomUUID();
        var next = UUID.randomUUID();
        assertThat(admissions.begin(command, first)).isEqualTo(Action.SEND);
        assertThat(
                        jdbc.update(
                                """
                UPDATE broker_claim_admissions SET sending_until=UTC_TIMESTAMP(3)-INTERVAL 1 SECOND
                WHERE claim_id=? AND sending_token=?
                """,
                                id.toString(),
                                first.toString()))
                .isOne();
        assertThat(admissions.begin(command, next)).isEqualTo(Action.SEND);
        admissions.release(id, first);
        assertThatThrownBy(() -> admissions.begin(command, UUID.randomUUID()))
                .isInstanceOfSatisfying(
                        BusinessException.class,
                        e -> assertThat(e.code()).isEqualTo(ErrorCode.RESULT_UNKNOWN));
        admissions.release(id, next);
        assertThat(admissions.confirmed(id)).isFalse();
        assertThat(admissions.begin(command, UUID.randomUUID())).isEqualTo(Action.SEND);
        admissions.confirm(id);
        assertThat(admissions.begin(command, first)).isEqualTo(Action.CONFIRMED);
        assertThat(
                        jdbc.queryForObject(
                                """
                SELECT COUNT(*) FROM broker_claim_admissions WHERE claim_id=? AND engine_version=2
                  AND sending_until IS NULL AND sending_token IS NULL
                """,
                                Integer.class,
                                id.toString()))
                .isOne();
    }

    @Test
    void decisionBeforeAckAndPreMigrationDecisionBothExcludeNewSends() {
        for (long campaign : new long[] {804003, 804004}) {
            var command = new ClaimCommand(campaign, 996, Instant.now());
            var id = command.claimId();
            if (campaign == 804003)
                assertThat(admissions.begin(command, UUID.randomUUID())).isEqualTo(Action.SEND);
            jdbc.update(
                    """
                    INSERT INTO claim_results(claim_id,campaign_id,user_id,rejection)
                    VALUES (?,?,?,'OUT_OF_STOCK')
                    """,
                    id.toString(),
                    campaign,
                    command.userId());
            assertThat(admissions.begin(command, UUID.randomUUID())).isEqualTo(Action.DECIDED);
            assertThat(admissions.confirmed(id)).isFalse();
            if (campaign == 804003) admissions.confirm(id);
            assertThat(decisions.find(id, command.userId()).orElseThrow().status())
                    .isEqualTo("REJECTED");
        }
    }

    private String confirmedAt(UUID id) {
        return jdbc.queryForObject(
                "SELECT confirmed_at FROM broker_claim_admissions WHERE claim_id=?",
                String.class,
                id.toString());
    }
}
