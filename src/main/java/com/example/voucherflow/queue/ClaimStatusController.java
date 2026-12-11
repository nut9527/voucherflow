package com.example.voucherflow.queue;

import java.util.UUID;

import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.example.voucherflow.common.ApiResponse;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.identity.CurrentUser;

@RestController
@RequestMapping("/api/me/claims")
public class ClaimStatusController {
    private final CurrentUser user;
    private final ClaimDecisions decisions;
    private final ClaimTickets tickets;
    private final ClaimPollDelay pollDelay;
    private final ClaimStatusCache cache;
    private final ClaimResultDetails details;

    public ClaimStatusController(
            CurrentUser user, ClaimDecisions decisions, ClaimTickets tickets, ClaimPollDelay pollDelay,
            ClaimStatusCache cache, ClaimResultDetails details) {
        this.user = user;
        this.decisions = decisions;
        this.tickets = tickets;
        this.pollDelay = pollDelay;
        this.cache = cache;
        this.details = details;
    }

    @GetMapping("/{claimId}")
    public ResponseEntity<ApiResponse<ClaimResultView>> get(
            @PathVariable UUID claimId,
            @RequestHeader(value = "X-Claim-Ticket", required = false) String ticket,
            @RequestParam(defaultValue = "false") boolean includeVoucher) {
        long userId = user.requireUserId();
        var result = cache.lookup(claimId, userId, tickets.verifies(claimId, userId, ticket), includeVoucher,
                        () -> decisions.find(claimId, userId))
                .orElseThrow(() -> new BusinessException(ErrorCode.NOT_FOUND));
        var response = ResponseEntity.ok();
        if (includeVoucher) response.cacheControl(CacheControl.noStore().cachePrivate());
        if ("QUEUED".equals(result.status())) response.header("Retry-After", Integer.toString(pollDelay.seconds(claimId)));
        return response.body(ApiResponse.ok(details.response(claimId, userId, result, includeVoucher)));
    }

    @GetMapping("/by-campaign/{campaignId}")
    public ApiResponse<ClaimDecisions.Result> byCampaign(@PathVariable long campaignId) {
        long userId = user.requireUserId();
        var id = ClaimCommand.idFor(campaignId, userId);
        return ApiResponse.ok(cache.lookup(id, userId, false, () -> decisions.find(id, userId))
                .orElseThrow(() -> new BusinessException(ErrorCode.NOT_FOUND)));
    }
}
