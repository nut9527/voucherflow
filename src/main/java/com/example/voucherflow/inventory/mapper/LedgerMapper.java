package com.example.voucherflow.inventory.mapper;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import com.example.voucherflow.inventory.model.LedgerType;

/** 按订单记录库存流水，供幂等约束与本地对账使用。 */
@Mapper
public interface LedgerMapper {
    void insert(
            @Param("orderId") long orderId,
            @Param("campaignId") long campaignId,
            @Param("type") LedgerType type);
}
