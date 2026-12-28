package com.example.voucherflow.issuance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.example.voucherflow.campaign.CampaignReadService;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.identity.CurrentUser;
import com.example.voucherflow.queue.ClaimQueueGateway.Receipt;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

class StaticClaimReceiptTest {
    @Test
    void onlySqlUsesTheHotPrefixAndWaitRemainsOptional() {
        var receipt = new Receipt("a", "QUEUED", "sample", "/api/me/claims/a/wait");
        var hot = ClaimController.GatewayReceipt.from(receipt, true);
        assertThat(hot.statusUrl()).isEqualTo("/hot/api/me/claims/a");
        assertThat(hot.resultWaitUrl()).isEqualTo(hot.statusUrl() + "/wait");
        assertThat(hot.ticket()).isEqualTo(receipt.ticket());
        var broker = ClaimController.GatewayReceipt.from(receipt, false);
        assertThat(broker.statusUrl()).isEqualTo("/api/me/claims/a");
        assertThat(broker.resultWaitUrl()).isEqualTo(receipt.resultWaitUrl());
        var polling = new Receipt("a", "QUEUED", "sample", null);
        assertThat(ClaimController.GatewayReceipt.from(polling, true).resultWaitUrl()).isNull();
    }

    @Test
    void explicitHotPathRejectsDirectAndBrokerBeforeAdmission() {
        var campaigns = mock(CampaignReadService.class);
        var user = mock(CurrentUser.class);
        when(user.requireUserId()).thenReturn(8L);
        var controller = new ClaimController(null, null, campaigns, user, null, null, null);
        ReflectionTestUtils.setField(controller, "staticGateway", true);
        ReflectionTestUtils.setField(controller, "role", "hot");
        for (var mode : ClaimMode.values()) {
            when(campaigns.claimRoute(1L))
                    .thenReturn(
                            new CampaignReadService.ClaimRoute(mode, ClaimDispatch.BROKER, null));
            assertThatThrownBy(() -> controller.claim(1L))
                    .isInstanceOfSatisfying(
                            BusinessException.class,
                            e -> assertThat(e.code()).isEqualTo(ErrorCode.NOT_FOUND));
        }
    }
}
