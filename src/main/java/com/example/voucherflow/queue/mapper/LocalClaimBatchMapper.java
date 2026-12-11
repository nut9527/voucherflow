package com.example.voucherflow.queue.mapper;

import com.example.voucherflow.campaign.model.CampaignRow;
import java.util.List;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

@Mapper
public interface LocalClaimBatchMapper {
    record Key(long userId, String claimId) {}
    record Allocation(long userId, int bucket, String requestNo) {}

    int insertClaims(@Param("campaignId") long campaignId, @Param("claims") List<Key> claims);
    int insertRejections(@Param("campaignId") long campaignId, @Param("claims") List<Key> claims,
            @Param("reason") String reason);
    int insertOrders(@Param("campaign") CampaignRow campaign, @Param("orders") List<Allocation> orders);
    boolean anyExistingOrder(@Param("campaignId") long campaignId, @Param("claims") List<Key> claims);
    int linkDecisions(@Param("campaignId") long campaignId, @Param("claims") List<Key> claims);
}
