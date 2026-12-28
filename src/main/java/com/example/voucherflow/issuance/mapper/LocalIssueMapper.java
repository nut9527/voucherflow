package com.example.voucherflow.issuance.mapper;

import com.example.voucherflow.campaign.model.CampaignRow;
import com.example.voucherflow.redemption.model.VoucherRow;
import java.util.List;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

@Mapper
public interface LocalIssueMapper {
    record IssuedOrder(long id, long userId, int bucket) {}

    record IssuedVoucher(long id, long orderId, long userId) {}

    List<IssuedOrder> issuedOrders(
            @Param("campaign") CampaignRow campaign, @Param("users") List<Long> users);

    int writeLedger(
            @Param("campaign") CampaignRow campaign, @Param("orders") List<IssuedOrder> orders);

    int writeVouchers(
            @Param("campaign") CampaignRow campaign, @Param("orders") List<IssuedOrder> orders);

    int writeSingleVoucher(
            @Param("campaign") CampaignRow campaign,
            @Param("orders") List<IssuedOrder> orders,
            @Param("voucher") VoucherRow voucher);

    List<IssuedVoucher> issuedVouchers(@Param("orders") List<IssuedOrder> orders);

    int writeInboxNotifications(
            @Param("campaign") CampaignRow campaign,
            @Param("orders") List<IssuedOrder> orders,
            @Param("content") String content);

    int writeNotifications(
            @Param("campaign") CampaignRow campaign,
            @Param("vouchers") List<IssuedVoucher> vouchers,
            @Param("content") String content);

    int insertLedger(@Param("campaign") CampaignRow campaign, @Param("users") List<Long> users);

    int insertVouchers(@Param("campaign") CampaignRow campaign, @Param("users") List<Long> users);

    int insertSingleVoucher(
            @Param("campaign") CampaignRow campaign,
            @Param("users") List<Long> users,
            @Param("voucher") VoucherRow voucher);

    int insertNotifications(
            @Param("campaign") CampaignRow campaign,
            @Param("users") List<Long> users,
            @Param("content") String content);
}
