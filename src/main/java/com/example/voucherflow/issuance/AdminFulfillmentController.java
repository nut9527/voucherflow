package com.example.voucherflow.issuance;

import com.example.voucherflow.common.ApiResponse;
import com.example.voucherflow.common.PageQuery;
import com.example.voucherflow.common.PageResult;
import java.time.Instant;
import java.util.UUID;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** 供管理员筛选超时履约订单，查看单笔订单的详情与时间线。 */
@RestController
@RequestMapping("/api/admin")
public class AdminFulfillmentController {
    private final FulfillmentQueryService service;
    private final FulfillmentOperationsQuery operations;

    public AdminFulfillmentController(
            FulfillmentQueryService service, FulfillmentOperationsQuery operations) {
        this.service = service;
        this.operations = operations;
    }

    @GetMapping("/stores/{storeId}/settlement")
    public ApiResponse<FulfillmentOperationsQuery.Settlement> settlement(
            @PathVariable long storeId,
            @RequestParam(required = false) Long campaignId,
            @RequestParam(required = false) Instant asOf) {
        return ApiResponse.ok(operations.settlement(storeId, campaignId, asOf));
    }

    @GetMapping("/claims/{claimId}")
    public ApiResponse<FulfillmentOperationsQuery.ClaimTrace> claim(
            @PathVariable UUID claimId,
            @RequestParam(defaultValue = "false") boolean includeUnconfirmed) {
        return ApiResponse.ok(operations.claim(claimId, includeUnconfirmed));
    }

    @GetMapping("/fulfillments/overdue")
    public ApiResponse<PageResult<FulfillmentOperationsQuery.Summary>> overdue(
            @RequestParam(required = false) Long campaignId,
            @RequestParam(defaultValue = "300") long ageSeconds,
            @RequestParam(defaultValue = "0") long afterId,
            @RequestParam(defaultValue = "20") int size) {
        return ApiResponse.ok(
                operations.overdue(campaignId, ageSeconds, new PageQuery(afterId, size)));
    }

    @GetMapping("/fulfillments/{id}/timeline")
    public ApiResponse<FulfillmentOperationsQuery.Timeline> timeline(@PathVariable long id) {
        return ApiResponse.ok(operations.timeline(id));
    }

    @GetMapping("/fulfillments/{id}")
    public ApiResponse<FulfillmentDtos.OrderDetail> detail(@PathVariable long id) {
        return ApiResponse.ok(service.adminDetail(id));
    }
}
