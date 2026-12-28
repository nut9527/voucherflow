package com.example.voucherflow.inventory.mapper;

import com.example.voucherflow.inventory.StockUnitPool.Assignment;
import com.example.voucherflow.inventory.StockUnitPool.Unit;
import java.util.List;
import java.util.Optional;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

@Mapper
public interface StockUnitMapper {
    record Bucket(long campaignId, int bucketNo) {}

    record Quota(int remainingQuota, int nextUnitNo) {}

    int initializeQuotas(long campaignId);

    List<Bucket> refillCandidates(
            @Param("lowWater") int lowWater,
            @Param("limit") int limit,
            @Param("broker") boolean broker,
            @Param("inbox") boolean inbox);

    Optional<Quota> lockQuota(@Param("bucket") Bucket bucket);

    boolean batchExists(@Param("bucket") Bucket bucket, @Param("batchId") String batchId);

    int availableUnits(@Param("bucket") Bucket bucket);

    int advanceQuota(@Param("bucket") Bucket bucket, @Param("count") int count);

    int insertBatch(
            @Param("bucket") Bucket bucket,
            @Param("batchId") String batchId,
            @Param("firstUnitNo") int firstUnitNo,
            @Param("count") int count);

    int insertUnits(
            @Param("bucket") Bucket bucket,
            @Param("firstUnitNo") int firstUnitNo,
            @Param("count") int count);

    List<Unit> lockAvailable(
            @Param("campaignId") long campaignId,
            @Param("preferredBucket") int preferredBucket,
            @Param("count") int count,
            @Param("fallback") boolean fallback);

    int consume(
            @Param("campaignId") long campaignId,
            @Param("assignments") List<Assignment> assignments);

    boolean hasRemaining(long campaignId);
}
