package com.example.voucherflow.queue;

import com.example.voucherflow.queue.ClaimDecisions.Result;
import com.example.voucherflow.redemption.VoucherDtos;
import com.fasterxml.jackson.annotation.JsonInclude;

/** 本人响应专用。领取缓存与唤醒只使用领取决定和标识。 */
record ClaimResultView(
        String claimId,
        String status,
        String orderId,
        String voucherId,
        String reason,
        @JsonInclude(JsonInclude.Include.NON_NULL) VoucherDtos.Detail voucher) {
    ClaimResultView(Result result, VoucherDtos.Detail voucher) {
        this(
                result.claimId(),
                result.status(),
                result.orderId(),
                result.voucherId(),
                result.reason(),
                voucher);
    }
}
