package com.example.voucherflow.redemption;

import com.example.voucherflow.common.ApiResponse;
import com.example.voucherflow.common.PageQuery;
import com.example.voucherflow.redemption.RedemptionShiftQuery.Shift;
import jakarta.validation.constraints.Positive;
import java.time.Instant;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class RedemptionShiftController {
    private final RedemptionShiftQuery shifts;

    public RedemptionShiftController(RedemptionShiftQuery shifts) {
        this.shifts = shifts;
    }

    @GetMapping("/api/clerk/redemptions")
    public ApiResponse<Shift> clerkShift(
            @RequestParam @Positive long storeId,
            @RequestParam Instant from,
            @RequestParam Instant until,
            @RequestParam(defaultValue = "0") long afterId,
            @RequestParam(defaultValue = "20") int size) {
        return ApiResponse.ok(
                shifts.clerkShift(storeId, from, until, new PageQuery(afterId, size)));
    }

    @GetMapping("/api/admin/stores/{storeId}/redemptions")
    public ApiResponse<Shift> adminShift(
            @PathVariable @Positive long storeId,
            @RequestParam Instant from,
            @RequestParam Instant until,
            @RequestParam(defaultValue = "0") long afterId,
            @RequestParam(defaultValue = "20") int size) {
        return ApiResponse.ok(
                shifts.adminShift(storeId, from, until, new PageQuery(afterId, size)));
    }
}
