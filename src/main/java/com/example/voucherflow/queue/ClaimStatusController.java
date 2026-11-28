package com.example.voucherflow.queue;

import com.example.voucherflow.common.ApiResponse;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.identity.CurrentUser;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/me/claims")
public class ClaimStatusController {
    private final CurrentUser user;
    private final ClaimDecisions decisions;
    private final ClaimTickets tickets;

    public ClaimStatusController(CurrentUser user, ClaimDecisions decisions, ClaimTickets tickets) {
        this.user = user;
        this.decisions = decisions;
        this.tickets = tickets;
    }

    @GetMapping("/{claimId}")
    public ResponseEntity<ApiResponse<ClaimDecisions.Result>> get(
            @PathVariable UUID claimId,
            @RequestHeader(value = "X-Claim-Ticket", required = false) String ticket) {
        long userId = user.requireUserId();
        var result = decisions.find(claimId, userId);
        if (result.isPresent()) return ResponseEntity.ok(ApiResponse.ok(result.get()));
        if (!tickets.verifies(claimId, userId, ticket))
            throw new BusinessException(ErrorCode.NOT_FOUND);
        return ResponseEntity.ok()
                .header("Retry-After", "1")
                .body(
                        ApiResponse.ok(
                                new ClaimDecisions.Result(
                                        claimId.toString(), "QUEUED", null, null, null)));
    }

    @GetMapping("/by-campaign/{campaignId}")
    public ApiResponse<ClaimDecisions.Result> byCampaign(@PathVariable long campaignId) {
        long userId = user.requireUserId();
        return ApiResponse.ok(
                decisions
                        .find(ClaimCommand.idFor(campaignId, userId), userId)
                        .orElseThrow(() -> new BusinessException(ErrorCode.NOT_FOUND)));
    }
}
