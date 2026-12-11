package com.example.voucherflow.issuance.mapper;

import com.example.voucherflow.campaign.model.CampaignRow;
import com.example.voucherflow.redemption.model.VoucherRow;
import java.util.List;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

@Mapper
public interface LocalIssueMapper {
    int insertLedger(@Param("campaign") CampaignRow campaign, @Param("users") List<Long> users);
    int insertVouchers(@Param("campaign") CampaignRow campaign, @Param("users") List<Long> users);
    int insertSingleVoucher(@Param("campaign") CampaignRow campaign, @Param("users") List<Long> users,
            @Param("voucher") VoucherRow voucher);
    int insertNotifications(@Param("campaign") CampaignRow campaign, @Param("users") List<Long> users,
            @Param("content") String content);
}
