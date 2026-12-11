package com.example.voucherflow.queue.mapper;

import java.util.List;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

@Mapper
public interface ClaimInboxAdmissionMapper {
    record Existing(long userId, String claimId) {}

    record Admission(long userId, String claimId, int slotId) {}

    boolean previouslyAccepted(@Param("campaignId") long campaignId, @Param("userId") long userId,
            @Param("claimId") String claimId);

    List<Existing> existing(@Param("campaignId") long campaignId, @Param("userIds") List<Long> userIds);

    List<Integer> lockFreeSlots(@Param("campaignId") long campaignId, @Param("limit") int limit);

    int occupySlots(@Param("campaignId") long campaignId, @Param("slots") List<Integer> slots);

    int insert(@Param("campaignId") long campaignId, @Param("rows") List<Admission> rows);
}
