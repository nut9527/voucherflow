package com.example.voucherflow.queue;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.protection.BoundedSingleFlight;
import com.example.voucherflow.queue.ClaimDecisions.Result;
import com.example.voucherflow.redemption.VoucherDtos;
import com.example.voucherflow.redemption.VoucherOwnerKey;
import com.example.voucherflow.redemption.VoucherQueryService;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
final class ClaimResultDetails {
    private final VoucherQueryService vouchers;
    private final BoundedSingleFlight<VoucherOwnerKey, VoucherDtos.Detail> reads;
    private final Timer queryTime;
    private final ClaimVoucherBatchReader batches;
    private final DistributionSummary batchRows;

    ClaimResultDetails(ClaimStatusCache status, VoucherQueryService vouchers, MeterRegistry metrics,
            @Value("${voucherflow.messaging.result-voucher-batch-size:1}") int batchSize) {
        if (batchSize < 1 || batchSize > 32) throw new IllegalArgumentException("result-voucher-batch-size must be 1..32");
        this.vouchers = vouchers;
        this.reads = status.originFlights();
        this.queryTime = metrics.timer("vf.claim.result.voucher.origin.time");
        this.batchRows = metrics.summary("vf.claim.result.voucher.batch.rows");
        this.batches = batchSize == 1 ? null : batchReader(status, batchSize);
    }

    private ClaimVoucherBatchReader batchReader(ClaimStatusCache status, int batchSize) {
        BoundedSingleFlight<List<VoucherOwnerKey>, Map<VoucherOwnerKey, VoucherDtos.Detail>> batchGate =
                status.originFlights();
        return new ClaimVoucherBatchReader(batchSize, Duration.ofMillis(2), 2,
                owners -> batchGate.load(owners, () -> {
                    batchRows.record(owners.size());
                    return queryTime.record(() -> vouchers.ownedDetailsForUsers(owners));
                }));
    }

    @PreDestroy
    void close() {
        if (batches != null) batches.close();
    }

    ClaimResultView response(UUID claimId, long userId, Result result, boolean includeVoucher) {
        VoucherDtos.Detail detail = null;
        if (includeVoucher && "FULFILLED".equals(result.status())) {
            if (result.voucherId() == null || result.orderId() == null || !claimId.toString().equals(result.claimId())) {
                throw new BusinessException(ErrorCode.NOT_FOUND);
            }
            var owner = new VoucherOwnerKey(Long.parseLong(result.voucherId()), userId);
            detail = batches == null ? reads.load(owner, () -> {
                batchRows.record(1);
                return queryTime.record(() -> vouchers.ownedDetailForUser(owner.voucherId(), owner.userId()));
            }) : batches.read(owner);
            if (detail == null || !result.voucherId().equals(detail.id()) || !result.orderId().equals(detail.orderId())
                    || !claimId.equals(ClaimCommand.idFor(Long.parseLong(detail.campaignId()), userId))) {
                throw new BusinessException(ErrorCode.NOT_FOUND);
            }
        }
        return new ClaimResultView(result, detail);
    }
}
