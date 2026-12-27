package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.util.Optional;
import java.util.UUID;

import org.junit.jupiter.api.Test;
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
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.identity.CurrentUser;
import com.example.voucherflow.infrastructure.RocketMqRuntime;
import com.example.voucherflow.issuance.ClaimController;
import com.example.voucherflow.protection.AdmissionException;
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
        BrokerClaimAdmissions admissions;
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
                when(admissions.begin(any(), any())).thenReturn(BrokerClaimAdmissions.Action.SEND)
                                .thenReturn(BrokerClaimAdmissions.Action.CONFIRMED);
                when(tickets.sign(id, owner)).thenReturn("owner-ticket");
                if (backoff)
                        when(config.serviceRate()).thenReturn(80);
                when(budget.reserveForSubmit(campaign, id)).thenReturn(Optional.of("token"))
                                .thenReturn(Optional.of("token"))
                                .thenReturn(Optional.empty());
                when(budget.confirmed(campaign, id, "token", backoff)).thenReturn(500L)
                                .thenThrow(new DataAccessResourceFailureException("confirmation unavailable"));

                var gateway = new ClaimQueueGateway(broker, admissions, budget, tickets,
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
                var order = inOrder(admissions, sender, budget);
                order.verify(admissions).begin(any(), any());
                order.verify(sender).send(any());
                order.verify(admissions).confirm(id);
                order.verify(budget).confirmed(campaign, id, "token", backoff);
                verify(sender, times(1)).send(any(ClaimCommand.class));
                verifyNoInteractions(redis);
        }

        private ClaimQueueGateway gateway() {
                when(broker.getIfAvailable()).thenReturn(sender);
                when(sender.ready()).thenReturn(true);
                when(budget.reserveForSubmit(123, ClaimCommand.idFor(123, 456))).thenReturn(Optional.of("reserved"));
                return new ClaimQueueGateway(broker, admissions, budget, tickets,
                                new ClaimPollDelay(redis, config, false, false),
                                Clock.systemUTC(), new SimpleMeterRegistry(), false);
        }

        @Test
        void fullBudgetRecoversOnlyPreviouslyConfirmedClaimsWhenRedisHasNoReceipt() {
                var gateway = gateway();
                var id = ClaimCommand.idFor(123, 456);
                var full = AdmissionException.throttled(1000);
                when(budget.reserveForSubmit(123, id)).thenThrow(full);
                when(admissions.previouslyConfirmed(123, 456, id)).thenReturn(true, false);
                assertThat(gateway.submit(123, 456, 1).receipt().claimId()).isEqualTo(id.toString());
                assertThatThrownBy(() -> gateway.submit(123, 456, 1)).isSameAs(full);
                verify(sender, never()).send(any());
                verify(admissions, never()).begin(any(), any());
        }

        @Test
        void unavailableJournalBeforeSendingNeverContactsProducer() {
                var gateway = gateway();
                when(admissions.begin(any(), any())).thenThrow(new DataAccessResourceFailureException("prepare"));
                assertThatThrownBy(() -> gateway.submit(123, 456, 1)).isInstanceOfSatisfying(BusinessException.class,
                                ex -> assertThat(ex.code()).isEqualTo(ErrorCode.SYSTEM_BUSY));
                verify(sender, never()).send(any());
                verifyNoInteractions(tickets);
        }

        @Test
        void brokerTimeoutKeepsUnconfirmedIntentButReleasesOnlyThisAttempt() {
                var gateway = gateway();
                var id = ClaimCommand.idFor(123, 456);
                when(admissions.begin(any(), any())).thenReturn(BrokerClaimAdmissions.Action.SEND);
                doThrow(new BusinessException(ErrorCode.RESULT_UNKNOWN)).doNothing().when(sender).send(any());
                assertThatThrownBy(() -> gateway.submit(123, 456, 1)).isInstanceOfSatisfying(BusinessException.class,
                                ex -> assertThat(ex.code()).isEqualTo(ErrorCode.RESULT_UNKNOWN));
                verify(admissions).release(eq(id), any(UUID.class));
                verify(admissions, never()).confirm(any());
                verifyNoInteractions(tickets);
                assertThat(gateway.submit(123, 456, 1).receipt().claimId()).isEqualTo(id.toString());
                verify(sender, times(2)).send(any());
                verify(admissions).confirm(id);
        }

        @Test
        void lostSqlConfirmationAfterBrokerAckIsNotAnAcceptedResponse() {
                var gateway = gateway();
                var id = ClaimCommand.idFor(123, 456);
                when(admissions.begin(any(), any())).thenReturn(BrokerClaimAdmissions.Action.SEND);
                doThrow(new DataAccessResourceFailureException("confirm")).when(admissions).confirm(id);
                assertThatThrownBy(() -> gateway.submit(123, 456, 1)).isInstanceOfSatisfying(BusinessException.class,
                                ex -> assertThat(ex.code()).isEqualTo(ErrorCode.RESULT_UNKNOWN));
                verify(sender).send(any());
                verify(admissions, never()).release(any(), any());
                verify(budget, never()).confirmed(123, id, "reserved", false);
                verifyNoInteractions(tickets);
        }
}
