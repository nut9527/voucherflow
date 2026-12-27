package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import com.example.voucherflow.campaign.CampaignPolicy;
import com.example.voucherflow.campaign.CampaignReadService;
import com.example.voucherflow.campaign.CampaignService;
import com.example.voucherflow.campaign.cache.CampaignCacheInvalidator;
import com.example.voucherflow.campaign.mapper.CampaignMapper;
import com.example.voucherflow.campaign.model.CampaignRow;
import com.example.voucherflow.campaign.model.CampaignStatus;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.fulfillment.FulfillmentProperties;
import com.example.voucherflow.fulfillment.SupplierStore;
import com.example.voucherflow.identity.CurrentUser;
import com.example.voucherflow.inventory.InventoryService;
import com.example.voucherflow.issuance.ClaimService;
import com.example.voucherflow.issuance.mapper.OrderMapper;
import com.example.voucherflow.issuance.model.FulfillmentStatus;
import com.example.voucherflow.issuance.model.OrderView;

/** 验证供应商履约关闭后禁止创建新业务，但已存在订单仍可幂等返回。 */
class SupplierAdmissionTest {
        private final CurrentUser currentUser = mock(CurrentUser.class);
        private final CampaignMapper campaigns = mock(CampaignMapper.class);
        private final OrderMapper orders = mock(OrderMapper.class);
        private final InventoryService inventory = mock(InventoryService.class);
        private final FulfillmentProperties fulfillment = new FulfillmentProperties();
        private final TransactionTemplate tx = new TransactionTemplate(mock(PlatformTransactionManager.class));
        private final CampaignRow campaign = new CampaignRow();
        private final ClaimService claims = new ClaimService(
                        currentUser,
                        campaigns,
                        orders,
                        inventory,
                        mock(com.example.voucherflow.issuance.LocalIssueWriter.class),
                        tx,
                        fulfillment,
                        mock(SupplierStore.class),
                        new com.example.voucherflow.protection.DirectClaimConcurrency(
                                false, 1, 0, new io.micrometer.core.instrument.simple.SimpleMeterRegistry()),
                        mock(com.example.voucherflow.inventory.StockUnitPool.class));

        @BeforeEach
        void setup() {
                fulfillment.setEnabled(false);
                when(currentUser.requireUserId()).thenReturn(42L);
                campaign.setId(1L);
                campaign.setName("暂停发布");
                campaign.setTotalStock(1);
                campaign.setStoreId(1L);
                campaign.setRedeemableItem("饮品");
                campaign.setUsageRules("到店兑换");
                campaign.setStatus(CampaignStatus.DRAFT);
                campaign.setStartAt(Instant.EPOCH);
                campaign.setEndAt(Instant.EPOCH.plusSeconds(3600));
                campaign.setRedeemEndAt(Instant.EPOCH.plusSeconds(7200));
                campaign.setFulfillmentMode(FulfillmentMode.SUPPLIER);
                campaign.setSupplierId("simulator");
                campaign.setProductCode("course");
                campaign.setContractVersion("v1");
                when(campaigns.lockById(1)).thenReturn(Optional.of(campaign));
                when(campaigns.shareForDirectClaim(1, 42))
                                .thenReturn(Optional.of(new CampaignMapper.DirectClaimLookup(campaign, false)));
        }

        @Test
        void disabledSupplierRejectsCampaignPublication() {
                var service = new CampaignService(
                                campaigns,
                                new CampaignPolicy(),
                                currentUser,
                                Clock.systemUTC(),
                                tx,
                                mock(CampaignReadService.class),
                                mock(CampaignCacheInvalidator.class),
                                fulfillment,
                                mock(com.example.voucherflow.inventory.StockUnitPool.class),
                                mock(com.example.voucherflow.campaign.CampaignPublicationRoutes.class));
                assertThatThrownBy(() -> service.publish(1))
                                .isInstanceOfSatisfying(
                                                BusinessException.class,
                                                error -> assertThat(error.code())
                                                                .isEqualTo(ErrorCode.INVALID_CAMPAIGN_STATE));
                verify(campaigns, never()).publishDraft(anyLong());
        }

        @Test
        void disabledSupplierRejectsClaimBeforeReservingStock() {
                campaign.setStatus(CampaignStatus.ACTIVE);
                assertThatThrownBy(() -> claims.claim(1))
                                .isInstanceOfSatisfying(
                                                BusinessException.class,
                                                error -> assertThat(error.code()).isEqualTo(ErrorCode.SYSTEM_BUSY));
                verifyNoInteractions(inventory);
                verifyNoInteractions(orders);
        }

        @Test
        void disabledSupplierStillReplaysExistingOrder() {
                when(campaigns.shareForDirectClaim(1, 42))
                                .thenReturn(Optional.of(new CampaignMapper.DirectClaimLookup(campaign, true)));
                when(orders.findByCampaignAndUser(1, 42))
                                .thenReturn(
                                                Optional.of(
                                                                new OrderView(
                                                                                7,
                                                                                1,
                                                                                42,
                                                                                "暂停发布",
                                                                                FulfillmentStatus.PENDING,
                                                                                null,
                                                                                Instant.MAX,
                                                                                Instant.EPOCH,
                                                                                null)));
                var replay = claims.claim(1);
                assertThat(replay.orderId()).isEqualTo("7");
                assertThat(replay.replayed()).isTrue();
                verifyNoInteractions(inventory);
        }
}
