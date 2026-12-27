package com.example.voucherflow.reconciliation;

import com.example.voucherflow.common.ApiResponse;
import com.example.voucherflow.common.PageQuery;
import com.example.voucherflow.common.PageResult;
import com.example.voucherflow.identity.CurrentUser;
import com.example.voucherflow.reconciliation.SupplierStatementStore.Batch;
import com.example.voucherflow.reconciliation.SupplierStatementStore.Finding;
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
    private final SupplierStatementStore store;

    public SupplierStatementController(
            CurrentUser user, SupplierStatementService service, SupplierStatementStore store) {
        this.user = user;
        this.service = service;
        this.store = store;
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
        return ApiResponse.ok(store.batch(batchId.toString(), false));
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
        var query = new PageQuery(afterId, size);
        store.batch(batchId.toString(), false);
        return ApiResponse.ok(
                PageResult.of(
                        store.diffs(batchId.toString(), query.afterId(), query.size() + 1),
                        query.size(),
                        Finding::id));
    }
}
