package com.example.voucherflow.inventory.mapper;

import java.time.Instant;
import java.util.Optional;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import com.example.voucherflow.campaign.model.CampaignRow;
import com.example.voucherflow.campaign.model.CampaignStatus;

/** 通过条件更新预留、确认或释放库存，并查询预留失败时的活动状态。 */
@Mapper
public interface InventoryMapper {
        int reserve(@Param("campaign") CampaignRow campaign, @Param("limit") int limit);

        int issueLocal(@Param("campaign") CampaignRow campaign, @Param("bucket") int bucket,
                        @Param("quantity") int quantity);

        Optional<Integer> remainingBucket(@Param("campaign") CampaignRow campaign);

        int confirm(long orderId);

        int release(long orderId);

        Optional<Availability> diagnoseAvailability(long campaignId);

        record Availability(
                        CampaignStatus status,
                        Instant startAt,
                        Instant endAt,
                        int availableStock,
                        int reservedStock,
                        Instant observedAt) {
        }
}
