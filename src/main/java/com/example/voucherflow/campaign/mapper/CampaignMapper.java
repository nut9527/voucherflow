package com.example.voucherflow.campaign.mapper;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.example.voucherflow.campaign.model.CampaignRow;
import com.example.voucherflow.campaign.model.CampaignStatus;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;

/** 映射活动查询与状态变更，提供业务事务使用的活动行锁。 */
@Mapper
public interface CampaignMapper extends BaseMapper<CampaignRow> {
        void insertDraft(CampaignRow row);

        boolean storeExists(@Param("storeId") long storeId);

        int updateDraft(@Param("id") long id, @Param("params") UpdateDraftParams params);

        Optional<CampaignRow> findById(long id);

        Optional<CampaignRow> shareById(long id);

        record DirectClaimLookup(CampaignRow campaign, boolean orderExists) {}

        Optional<DirectClaimLookup> shareForDirectClaim(@Param("id") long id, @Param("userId") long userId);

        record InboxLookup(CampaignRow campaign, boolean receiptExists) {}

        Optional<InboxLookup> shareForInbox(@Param("id") long id, @Param("userIds") List<Long> userIds);

        Optional<Integer> localQueueBucketCount(long id);

        int initializeBuckets(long id);

        int initializeInboxSlots(@Param("campaignId") long campaignId, @Param("slots") List<Integer> slots);

        Optional<CampaignRow> lockById(@Param("id") long id);

        default Optional<CampaignRow> findPublicById(long id) {
                return Optional.ofNullable(
                                selectOne(
                                                Wrappers.<CampaignRow>lambdaQuery()
                                                                .eq(CampaignRow::getId, id)
                                                                .ne(CampaignRow::getStatus, CampaignStatus.DRAFT)));
        }

        int publishDraft(@Param("id") long id);

        int disableActive(@Param("id") long id);

        default List<CampaignRow> findPublicPage(long afterId, int limit, Long storeId) {
                return findPage(afterId, limit, true, storeId);
        }

        List<CampaignRow> findAdminPage(@Param("afterId") long afterId, @Param("limit") int limit);

        private List<CampaignRow> findPage(long afterId, int limit, boolean publicOnly, Long storeId) {
                return selectList(
                                Wrappers.<CampaignRow>lambdaQuery()
                                                .gt(CampaignRow::getId, afterId)
                                                .eq(storeId != null, CampaignRow::getStoreId, storeId)
                                                .ne(publicOnly, CampaignRow::getStatus, CampaignStatus.DRAFT)
                                                .orderByAsc(CampaignRow::getId)
                                                .last("LIMIT " + limit));
        }

        record UpdateDraftParams(
                        String name,
                        String description,
                        int totalStock,
                        Instant startAt,
                        Instant endAt,
                        Instant redeemEndAt,
                        FulfillmentMode fulfillmentMode,
                        String supplierId,
                        String productCode,
                        String contractVersion,
                        long storeId,
                        String redeemableItem,
                        String usageRules,
                        ClaimMode claimMode,
                        int claimEngineVersion,
                        ClaimDispatch claimDispatch) {
        }
}
