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

    default List<Long> dueCampaigns(int limit) {
        return scanCampaigns(limit, 0);
    }

    List<Long> scanCampaigns(@Param("limit") int limit, @Param("graceMs") int graceMs);

    /** 一次锁定读只返回一个活动，集合顺序与待办索引一致。 */
    final class LockedBatch extends CampaignRow {
        private final List<Pending> pending = new java.util.ArrayList<>();

        public List<Pending> getPending() {
            return pending;
        }
    }

    Optional<LockedBatch> lockDueBatch(
            @Param("campaignId") long campaignId, @Param("limit") int limit);

    List<Pending> lockDue(@Param("campaignId") long campaignId, @Param("limit") int limit);

    List<Pending> lockOriginal(
            @Param("campaignId") long campaignId, @Param("claims") List<Pending> claims);

    List<Slot> lockSlots(
            @Param("campaignId") long campaignId, @Param("claims") List<Pending> claims);

    boolean hasDecision(
            @Param("campaignId") long campaignId, @Param("claims") List<Pending> claims);

    int confirmedCount(@Param("campaignId") long campaignId, @Param("ids") List<String> ids);

    int isolate(@Param("campaignId") long campaignId, @Param("claims") List<Pending> claims);

    void recordIsolation(@Param("claims") List<Pending> claims);

    void pauseCampaign(@Param("campaignId") long campaignId);

    boolean soldOut(@Param("campaignId") long campaignId);

    int confirmSellout(@Param("campaignId") long campaignId);

    int finish(@Param("campaignId") long campaignId, @Param("claims") List<Pending> claims);

    int release(@Param("campaignId") long campaignId, @Param("claims") List<Pending> claims);

    int finishAndRelease(
            @Param("campaignId") long campaignId, @Param("claims") List<Pending> claims);

    int retryLater(@Param("campaignId") long campaignId, @Param("claims") List<Pending> claims);
}
