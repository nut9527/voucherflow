package com.example.voucherflow.queue.mapper;

import com.example.voucherflow.campaign.model.CampaignRow;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

@Mapper
public interface ClaimInboxWorkerMapper {
    record Pending(String claimId, long userId, int slotId, Instant acceptedAt) {}

    record Slot(int slotId, boolean occupied) {}

    List<Long> dueCampaigns(@Param("limit") int limit);

    Optional<CampaignRow> shareDueCampaign(@Param("campaignId") long campaignId);

    List<Pending> lockDue(@Param("campaignId") long campaignId, @Param("limit") int limit);

    List<Pending> lockOriginal(@Param("campaignId") long campaignId, @Param("claims") List<Pending> claims);

    List<Slot> lockSlots(@Param("campaignId") long campaignId, @Param("claims") List<Pending> claims);

    boolean hasDecision(@Param("campaignId") long campaignId, @Param("claims") List<Pending> claims);

    int confirmedCount(@Param("campaignId") long campaignId, @Param("ids") List<String> ids);

    int isolate(@Param("campaignId") long campaignId, @Param("claims") List<Pending> claims);

    void recordIsolation(@Param("claims") List<Pending> claims);

    void pauseCampaign(@Param("campaignId") long campaignId);

    boolean soldOut(@Param("campaignId") long campaignId);

    int confirmSellout(@Param("campaignId") long campaignId);

    int finish(@Param("campaignId") long campaignId, @Param("claims") List<Pending> claims);

    int release(@Param("campaignId") long campaignId, @Param("claims") List<Pending> claims);

    int finishAndRelease(@Param("campaignId") long campaignId, @Param("claims") List<Pending> claims);

    int retryLater(@Param("campaignId") long campaignId, @Param("claims") List<Pending> claims);
}
