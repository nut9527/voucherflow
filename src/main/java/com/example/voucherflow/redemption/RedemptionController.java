package com.example.voucherflow.redemption;

import com.example.voucherflow.common.ApiResponse;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/** 提供券核销入口，操作者权限和幂等处理由核销服务统一完成。 */
@RestController
public class RedemptionController {
    private final RedemptionService service;
    private final Counter attempts;
    private final Counter slow;

    public RedemptionController(RedemptionService service, MeterRegistry metrics) {
        this.service = service;
        attempts = metrics.counter("vf.redemption.attempts");
        slow = metrics.counter("vf.redemption.above.300ms");
    }

    @PostMapping("/api/vouchers/{id}/redeem")
    public ApiResponse<VoucherDtos.RedemptionReceipt> redeem(@PathVariable long id) {
        return timed(() -> service.redeem(id));
    }

    public record CodeRequest(@NotNull @Pattern(regexp = "[0-9a-f]{32}") String code) {}

    @PostMapping("/api/clerk/redemptions")
    public ApiResponse<VoucherDtos.RedemptionReceipt> redeemCode(
            @Valid @RequestBody CodeRequest request) {
        return timed(() -> service.redeemByCode(request.code()));
    }

    private ApiResponse<VoucherDtos.RedemptionReceipt> timed(
            Supplier<VoucherDtos.RedemptionReceipt> redeem) {
        long started = System.nanoTime();
        try {
            return ApiResponse.ok(redeem.get());
        } finally {
            if (System.nanoTime() - started > TimeUnit.MILLISECONDS.toNanos(300)) slow.increment();
            attempts.increment();
        }
    }
}
