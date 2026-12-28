package com.example.voucherflow.issuance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.example.voucherflow.campaign.mapper.CampaignMapper;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.fulfillment.FulfillmentProperties;
import com.example.voucherflow.fulfillment.SupplierStore;
import com.example.voucherflow.identity.CurrentUser;
import com.example.voucherflow.inventory.InventoryService;
import com.example.voucherflow.inventory.StockUnitPool;
import com.example.voucherflow.issuance.mapper.OrderMapper;
import com.example.voucherflow.issuance.model.FulfillmentStatus;
import com.example.voucherflow.issuance.model.OrderView;
import com.example.voucherflow.protection.AdmissionException;
import com.example.voucherflow.protection.DirectClaimConcurrency;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.TransactionTemplate;

class DirectClaimRecoveryTest {
    private final TransactionTemplate tx = mock(TransactionTemplate.class);
    private final OrderMapper orders = mock(OrderMapper.class);
    private final DirectClaimConcurrency permits =
            spy(new DirectClaimConcurrency(true, 1, 0, new SimpleMeterRegistry(), true));
    private final CurrentUser user = mock(CurrentUser.class);
    private final ClaimService service = claimService(permits);

    private ClaimService claimService(DirectClaimConcurrency gate) {
        return new ClaimService(
                user,
                mock(CampaignMapper.class),
                orders,
                mock(InventoryService.class),
                mock(LocalIssueWriter.class),
                tx,
                new FulfillmentProperties(),
                mock(SupplierStore.class),
                gate,
                mock(StockUnitPool.class));
    }

    @Test
    void burstWaitTimeoutRejectsBeforeStartingATransactionOrReadingAnOrder() {
        var metrics = new SimpleMeterRegistry();
        var gate = new DirectClaimConcurrency(true, 1, 5, metrics, true, 150);
        var claims = claimService(gate);
        when(user.requireUserId()).thenReturn(42L);

        gate.execute(
                () -> {
                    assertThatThrownBy(() -> claims.claim(1))
                            .isInstanceOfSatisfying(
                                    AdmissionException.class,
                                    denied -> {
                                        assertThat(denied.status()).isEqualTo(429);
                                        assertThat(denied.scope()).isEqualTo("concurrency");
                                    });
                    verifyNoInteractions(tx, orders);
                    return null;
                });

        assertThat(metrics.get("vf.claim.direct.waiting").gauge().value()).isZero();
        assertThat(metrics.get("vf.claim.direct.contended").counter().count()).isOne();
        assertThat(metrics.get("vf.claim.direct.wait.granted").counter().count()).isZero();
        assertThat(gate.execute(() -> 42)).isEqualTo(42);
    }

    @Test
    void retryAcquiresAnotherPermitAndAmbiguousCommitReadsOutsideTheWritePermit() {
        when(user.requireUserId()).thenReturn(42L);
        when(tx.execute(any()))
                .thenThrow(new PessimisticLockingFailureException("first attempt rolled back"))
                .thenThrow(new TransactionSystemException("lost connection during commit"));
        var order =
                new OrderView(
                        7,
                        1,
                        42,
                        "local",
                        FulfillmentStatus.FULFILLED,
                        9L,
                        Instant.MAX,
                        Instant.EPOCH,
                        Instant.EPOCH);
        when(orders.findByCampaignAndUser(1, 42))
                .thenAnswer(
                        call -> {
                            verify(permits, times(2)).execute(any());
                            // Even with just one write permit a different write can now proceed.
                            return permits.execute(() -> Optional.of(order));
                        });

        var result = service.claim(1);
        assertThat(result.replayed()).isTrue();
        assertThat(result.orderId()).isEqualTo("7");
        assertThat(result.voucherId()).isEqualTo("9");
        verify(tx, times(2)).execute(any());
        verify(orders).findByCampaignAndUser(1, 42);
    }

    @Test
    void unavailablePrimaryReadPreservesUnknownOutcomeAndDoesNotRetryTheWrite() {
        when(user.requireUserId()).thenReturn(42L);
        when(tx.execute(any())).thenThrow(new TransactionSystemException("unknown commit"));
        var otherReads = permits.<Long, Object>recoveryGate();
        otherReads.load(
                1L,
                () ->
                        otherReads.load(
                                2L,
                                () -> {
                                    assertThatThrownBy(() -> service.claim(1))
                                            .isInstanceOfSatisfying(
                                                    BusinessException.class,
                                                    failure ->
                                                            assertThat(failure.code())
                                                                    .isEqualTo(
                                                                            ErrorCode
                                                                                    .RESULT_UNKNOWN));
                                    return null;
                                }));
        verify(tx).execute(any());
        verifyNoInteractions(orders);
        assertThat(permits.execute(() -> 1)).isOne();
    }
}
