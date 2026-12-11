package com.example.voucherflow.redemption;

/** 本人券查询的配对条件。 */
public record VoucherOwnerKey(long voucherId, long userId) {}
