package com.example.voucherflow.reconciliation;

import com.example.voucherflow.common.ApiResponse;
import com.example.voucherflow.common.PageQuery;
import com.example.voucherflow.common.PageResult;
import com.example.voucherflow.identity.CurrentUser;
import com.example.voucherflow.reconciliation.ReconciliationDtos.Batch;
import com.example.voucherflow.reconciliation.ReconciliationDtos.Finding;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import java.util.UUID;
import org.springframework.web.bind.annotation.*;

/** 由管理员显式推进一个批次。客户端只传批次号，游标、账期和证据均取自已提交的记录。 */
@RestController
@RequestMapping("/api/admin/reconciliation/statements")
public class SupplierStatementController {
    public record Request(@NotNull UUID batchId, @NotNull Long fromMs, @NotNull Long untilMs) {}

    private final CurrentUser user;
    private final SupplierStatementService service;

    public SupplierStatementController(CurrentUser user, SupplierStatementService service) {
        this.user = user;
        this.service = service;
    }

    @PostMapping
    public ApiResponse<Batch> create(@Valid @RequestBody Request request) {
        long operator = user.requireAdminId();
        return ApiResponse.ok(
                service.create(
                        request.batchId().toString(),
                        request.fromMs(),
                        request.untilMs(),
                        operator));
    }

    @GetMapping("/{batchId}")
    public ApiResponse<Batch> detail(@PathVariable UUID batchId) {
        user.requireAdminId();
        return ApiResponse.ok(service.detail(batchId.toString()));
    }

    @PostMapping("/{batchId}/advance")
    public ApiResponse<Batch> advance(@PathVariable UUID batchId) {
        return ApiResponse.ok(service.advance(batchId.toString(), user.requireAdminId()));
    }

    @GetMapping("/{batchId}/diffs")
    public ApiResponse<PageResult<Finding>> diffs(
            @PathVariable UUID batchId,
            @RequestParam(defaultValue = "0") long afterId,
            @RequestParam(defaultValue = "20") int size) {
        user.requireAdminId();
        return ApiResponse.ok(service.diffs(batchId.toString(), new PageQuery(afterId, size)));
    }
}
