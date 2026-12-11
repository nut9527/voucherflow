package com.example.voucherflow.queue.mapper;

import java.time.Instant;
import java.util.List;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

@Mapper
public interface ClaimInboxWorkerMapper {
    record Pending(String claimId, long userId, int slotId, Instant acceptedAt) {}

    List<Long> dueCampaigns(@Param("limit") int limit);

    List<Pending> lockDue(@Param("campaignId") long campaignId, @Param("limit") int limit);

    int finish(@Param("campaignId") long campaignId, @Param("claims") List<Pending> claims);

    int release(@Param("campaignId") long campaignId, @Param("claims") List<Pending> claims);

    int retryLater(@Param("campaignId") long campaignId, @Param("claims") List<Pending> claims);
}
