package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.util.Optional;

import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;

import com.example.voucherflow.campaign.CampaignDtos;
import com.example.voucherflow.campaign.CampaignReadService;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.CampaignPhase;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.common.ApiResponse;
import com.example.voucherflow.identity.CurrentUser;
import com.example.voucherflow.infrastructure.RocketMqRuntime;
import com.example.voucherflow.issuance.ClaimController;
import com.example.voucherflow.issuance.ClaimService;
import com.example.voucherflow.protection.ClaimAdmissionService;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

@ExtendWith(MockitoExtension.class)
class ClaimReceiptTest {
        @Mock
        ObjectProvider<RocketMqRuntime> broker;
        @Mock
        RocketMqRuntime sender;
        @Mock
        ClaimQueueBudget budget;
        @Mock
        ClaimQueueProperties config;
        @Mock
        ClaimTickets tickets;
        @Mock
        StringRedisTemplate redis;
        @Mock
        CurrentUser user;
        @Mock
        CampaignReadService campaigns;

        @ParameterizedTest
        @CsvSource({ "false, false", "true, true" })
        void receiptRequestsRankOnlyWithInitialBackoffAndFallsBackOnFailureOrDuplicate(
                        boolean backoff, boolean waitEnabled) {
                long campaign = 123, owner = 456;
                var id = ClaimCommand.idFor(campaign, owner);
                when(user.requireUserId()).thenReturn(owner);
                when(campaigns.claimRoute(campaign))
                                .thenReturn(new CampaignReadService.ClaimRoute(
                                                ClaimMode.QUEUED, ClaimDispatch.BROKER, FulfillmentMode.LOCAL));
                var detail = mock(CampaignDtos.Detail.class);
                when(campaigns.detail(campaign)).thenReturn(detail);
                when(detail.phase()).thenReturn(CampaignPhase.CLAIMABLE);
                when(broker.getIfAvailable()).thenReturn(sender);
                when(sender.ready()).thenReturn(true);
                when(tickets.sign(id, owner)).thenReturn("owner-ticket");
                if (backoff)
                        when(config.serviceRate()).thenReturn(80);
                when(budget.reserveForSubmit(campaign, id)).thenReturn(Optional.of("token"))
                                .thenReturn(Optional.of("token"))
                                .thenReturn(Optional.empty());
                when(budget.confirmed(campaign, id, "token", backoff)).thenReturn(500L)
                                .thenThrow(new DataAccessResourceFailureException("confirmation unavailable"));

                var gateway = new ClaimQueueGateway(broker, budget, tickets,
                                new ClaimPollDelay(redis, config, true, backoff),
                                Clock.systemUTC(), new SimpleMeterRegistry(), waitEnabled);
                var controller = new ClaimController(mock(ClaimService.class), mock(ClaimAdmissionService.class),
                                campaigns, user, gateway, mock(ClaimDecisions.class), mock(ClaimInboxAdmission.class));
                var first = controller.claim(campaign);
                assertThat(first.getStatusCode().value()).isEqualTo(202);
                if (backoff) {
                        assertThat(first.getHeaders().getFirst("Retry-After")).isIn("2", "3");
                } else {
                        assertThat(first.getHeaders().getFirst("Retry-After")).isEqualTo("1");
                }
                assertThat(((ApiResponse<?>) first.getBody()).data())
                                .isEqualTo(new ClaimQueueGateway.Receipt(id.toString(), "QUEUED", "owner-ticket",
                                                waitEnabled ? "/api/me/claims/" + id + "/wait" : null));
                assertThat(controller.claim(campaign).getHeaders().getFirst("Retry-After")).isEqualTo("1");
                assertThat(controller.claim(campaign).getHeaders().getFirst("Retry-After")).isEqualTo("1");
                verify(sender, times(2)).send(any(ClaimCommand.class));
                verifyNoInteractions(redis);
        }
}
