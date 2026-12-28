package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.identity.CurrentUser;
import com.example.voucherflow.redemption.VoucherDtos;
import com.example.voucherflow.redemption.VoucherQueryService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

@ExtendWith(MockitoExtension.class)
class ClaimStatusControllerTest {
    private static final UUID ID = new UUID(0, 2);
    private static final long OWNER = 21;
    @Mock CurrentUser user;
    @Mock ClaimQueueProperties config;
    @Mock ClaimDecisions decisions;
    @Mock VoucherQueryService vouchers;
    @Mock StringRedisTemplate redis;
    @Mock ZSetOperations<String, String> ranks;
    private ClaimTickets tickets;
    private ClaimStatusController controller;

    @BeforeEach
    void setup() {
        tickets = new ClaimTickets(config);
        var metrics = new SimpleMeterRegistry();
        var cache = new ClaimStatusCache(redis, null, metrics, false, 4);
        controller =
                new ClaimStatusController(
                        user,
                        decisions,
                        tickets,
                        new ClaimPollDelay(redis, config, true, false),
                        cache,
                        new ClaimResultDetails(cache, vouchers, metrics, 1),
                        Optional.empty());
    }

    @Test
    void queuedTicketGetsBoundedDelayThenImmediatelySeesCommittedOrder() {
        when(user.requireUserId()).thenReturn(OWNER);
        when(config.ticketSecret()).thenReturn("test-only-secret-for-claim-status-queries");
        when(config.serviceRate()).thenReturn(80);
        when(redis.opsForZSet()).thenReturn(ranks);
        when(ranks.rank(ClaimQueueBudget.ACCEPTED, ID.toString())).thenReturn(600L);
        var processing = new ClaimDecisions.Result(ID.toString(), "PROCESSING", "12", null, null);
        var issued = new ClaimDecisions.Result(ID.toString(), "FULFILLED", "12", "23", null);
        when(decisions.find(ID, OWNER))
                .thenReturn(Optional.empty(), Optional.of(processing), Optional.of(issued));
        var queued = controller.get(ID, tickets.sign(ID, OWNER), false);
        assertThat(queued.getBody().data().status()).isEqualTo("QUEUED");
        assertThat(queued.getHeaders().getFirst("Retry-After")).isEqualTo("5");
        assertThat(controller.get(ID, null, false).getBody().data())
                .isEqualTo(new ClaimResultView(processing, null));
        assertThat(controller.get(ID, null, false).getBody().data())
                .isEqualTo(new ClaimResultView(issued, null));
        verifyNoInteractions(vouchers);
    }

    @Test
    void ticketFromDifferentOwnerCannotQueryPendingClaim() {
        when(config.ticketSecret()).thenReturn("test-only-secret-for-claim-status-queries");
        when(user.requireUserId()).thenReturn(OWNER + 1);
        String ticket = tickets.sign(ID, OWNER);
        assertThatThrownBy(() -> controller.get(ID, ticket, true))
                .isInstanceOfSatisfying(
                        BusinessException.class,
                        ex -> assertThat(ex.code()).isEqualTo(ErrorCode.NOT_FOUND));
        verifyNoInteractions(redis, vouchers);
    }

    @Test
    void pollingIncludesTheSameOwnedVoucherAndPreventsCaching() throws Exception {
        long campaign = 33;
        UUID claim = ClaimCommand.idFor(campaign, OWNER);
        when(user.requireUserId()).thenReturn(OWNER);
        when(decisions.find(claim, OWNER))
                .thenReturn(
                        Optional.of(
                                new ClaimDecisions.Result(
                                        claim.toString(), "FULFILLED", "12", "23", null)));
        when(vouchers.ownedDetailForUser(23, OWNER))
                .thenReturn(
                        new VoucherDtos.Detail(
                                "23", "12", "33", "event", "UNUSED", null, null, null, "4", "shop",
                                "item", "rules", "code"));

        MockMvcBuilders.standaloneSetup(controller)
                .build()
                .perform(get("/api/me/claims/{claimId}", claim).param("includeVoucher", "true"))
                .andExpect(status().isOk())
                .andExpect(header().string("Cache-Control", "no-store, private"))
                .andExpect(jsonPath("$.data.voucherId").value("23"))
                .andExpect(jsonPath("$.data.voucher.redemptionCode").value("code"));
    }

    @Test
    void mismatchedCampaignCannotReturnTheVoucherCode() {
        UUID claim = ClaimCommand.idFor(31, OWNER);
        when(user.requireUserId()).thenReturn(OWNER);
        when(decisions.find(claim, OWNER))
                .thenReturn(
                        Optional.of(
                                new ClaimDecisions.Result(
                                        claim.toString(), "FULFILLED", "12", "23", null)));
        when(vouchers.ownedDetailForUser(23, OWNER))
                .thenReturn(
                        new VoucherDtos.Detail(
                                "23", "12", "33", "event", "UNUSED", null, null, null, "4", "shop",
                                "item", "rules", "code"));

        assertThatThrownBy(() -> controller.get(claim, null, true))
                .isInstanceOfSatisfying(
                        BusinessException.class,
                        ex -> assertThat(ex.code()).isEqualTo(ErrorCode.NOT_FOUND));
        assertThatThrownBy(() -> controller.byCampaign(31, true))
                .isInstanceOfSatisfying(
                        BusinessException.class,
                        ex -> assertThat(ex.code()).isEqualTo(ErrorCode.NOT_FOUND));
    }

    @Test
    void missingOrUnavailableRankFallsBackToOneSecond() {
        when(redis.opsForZSet()).thenReturn(ranks);
        when(ranks.rank(ClaimQueueBudget.ACCEPTED, ID.toString()))
                .thenReturn(null)
                .thenThrow(new DataAccessResourceFailureException("test"));
        var delay = new ClaimPollDelay(redis, config, true, false);
        assertThat(delay.seconds(ID)).isOne();
        assertThat(delay.seconds(ID)).isOne();
    }

    @Test
    void baselineDoesNotReadRedis() {
        var delay = new ClaimPollDelay(redis, config, false, true);
        assertThat(delay.initialBackoffEnabled()).isFalse();
        assertThat(delay.seconds(ID)).isOne();
        assertThat(delay.firstSeconds(ID, 600)).isOne();
        verifyNoInteractions(redis);
    }

    @Test
    void firstPollUsesConfirmationRankAndAllowsAnEarlierLookThanLaterPolls() {
        when(config.serviceRate()).thenReturn(80);
        var delay = new ClaimPollDelay(redis, config, true, true);
        assertThat(delay.firstSeconds(ID, -1)).isOne();
        assertThat(delay.firstSeconds(ID, 79)).isOne();
        assertThat(delay.firstSeconds(ID, 80)).isEqualTo(2);
        assertThat(delay.firstSeconds(ID, 600)).isEqualTo(3);
        assertThat(delay.firstSeconds(new UUID(0, 1), 600)).isEqualTo(2);
        verifyNoInteractions(redis);
    }
}
