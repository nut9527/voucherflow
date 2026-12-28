package com.example.voucherflow.queue;

import com.example.voucherflow.common.ApiResponse;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.identity.CurrentUser;
import java.util.Optional;
import java.util.UUID;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/me/claims")
public class ClaimStatusController {
    private final CurrentUser user;
    private final ClaimDecisions decisions;
    private final ClaimTickets tickets;
    private final ClaimPollDelay pollDelay;
    private final ClaimStatusCache cache;
    private final ClaimResultDetails details;
    private final Optional<ClaimRecovery> recovery;

    public ClaimStatusController(
            CurrentUser user,
            ClaimDecisions decisions,
            ClaimTickets tickets,
            ClaimPollDelay pollDelay,
            ClaimStatusCache cache,
            ClaimResultDetails details,
            Optional<ClaimRecovery> recovery) {
        this.user = user;
        this.decisions = decisions;
        this.tickets = tickets;
        this.pollDelay = pollDelay;
        this.cache = cache;
        this.details = details;
        this.recovery = recovery;
    }

    @GetMapping("/{claimId}")
    public ResponseEntity<ApiResponse<ClaimResultView>> get(
            @PathVariable UUID claimId,
            @RequestHeader(value = "X-Claim-Ticket", required = false) String ticket,
            @RequestParam(defaultValue = "false") boolean includeVoucher) {
        long userId = user.requireUserId();
        var result =
                cache.lookup(
                                claimId,
                                userId,
                                tickets.verifies(claimId, userId, ticket),
                                includeVoucher,
                                () -> decisions.find(claimId, userId))
                        .orElseThrow(() -> new BusinessException(ErrorCode.NOT_FOUND));
        var response = ResponseEntity.ok();
        if (includeVoucher) response.cacheControl(CacheControl.noStore().cachePrivate());
        if ("QUEUED".equals(result.status()))
            response.header("Retry-After", Integer.toString(pollDelay.seconds(claimId)));
        return response.body(
                ApiResponse.ok(details.response(claimId, userId, result, includeVoucher)));
    }

    @GetMapping("/by-campaign/{campaignId}")
    public ResponseEntity<?> byCampaign(
            @PathVariable long campaignId,
            @RequestParam(defaultValue = "false") boolean includeVoucher) {
        long userId = user.requireUserId();
        var id = ClaimCommand.idFor(campaignId, userId);
        // 失去回执时只查本人的持久记录。主库尚未看到提交不代表已拒绝，不补发申请。
        var noStore = CacheControl.noStore().cachePrivate();
        Optional<ClaimResultView> result;
        try {
            result =
                    recovery.isPresent()
                            ? recovery.get().find(id, userId, includeVoucher)
                            : cache.lookup(
                                            id,
                                            userId,
                                            false,
                                            true,
                                            () -> decisions.find(id, userId))
                                    .map(
                                            value ->
                                                    details.response(
                                                            id, userId, value, includeVoucher));
        } catch (BusinessException ex) {
            if (ex.code() != ErrorCode.RESULT_UNKNOWN) throw ex;
            return ResponseEntity.status(ex.code().httpStatus())
                    .cacheControl(noStore)
                    .header("Retry-After", "1")
                    .body(ApiResponse.error(ex.code().name(), "领取结果待确认，请稍后按原活动查询"));
        }
        if (result.isEmpty()) {
            return ResponseEntity.status(ErrorCode.NOT_FOUND.httpStatus())
                    .cacheControl(noStore)
                    .header("Retry-After", "1")
                    .body(ApiResponse.error(ErrorCode.NOT_FOUND.name(), "暂未查到本人领取记录，请稍后再查询"));
        }
        var response = ResponseEntity.ok().cacheControl(noStore);
        if ("QUEUED".equals(result.get().status())) response.header("Retry-After", "1");
        return response.body(ApiResponse.ok(result.get()));
    }
}
