package com.example.voucherflow.queue;

import com.example.voucherflow.common.ApiResponse;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.identity.CurrentUser;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.context.request.async.DeferredResult;

/** 通过受理票据异步等候本人领取终态。 */
@RestController
public class ClaimResultController {
    static final String PATH = "/api/me/claims/{claimId}/wait";

    private final CurrentUser user;
    private final ClaimTickets tickets;
    private final ClaimResultWait wait;
    private final boolean enabled;
    private final boolean inlineReady;

    ClaimResultController(
            CurrentUser user,
            ClaimTickets tickets,
            ClaimResultWait wait,
            @Value("${voucherflow.messaging.result-wait-enabled:false}") boolean enabled,
            @Value("${voucherflow.messaging.result-ready-inline:false}") boolean inlineReady) {
        this.user = user;
        this.tickets = tickets;
        this.wait = wait;
        this.enabled = enabled;
        this.inlineReady = inlineReady;
    }

    @GetMapping(PATH)
    public Object waitForResult(
            @PathVariable UUID claimId,
            @RequestHeader(value = "X-Claim-Ticket", required = false) String ticket,
            @RequestParam(defaultValue = "false") boolean includeVoucher) {
        long userId = user.requireUserId();
        if (!enabled || !tickets.verifies(claimId, userId, ticket)) {
            throw new BusinessException(ErrorCode.NOT_FOUND);
        }

        // The dedicated API runs on virtual threads. A committed view needs no Servlet redispatch.
        if (inlineReady) {
            var ready = wait.ready(claimId, userId, includeVoucher);
            if (ready.isPresent())
                return ResponseEntity.ok()
                        .cacheControl(CacheControl.noStore().cachePrivate())
                        .body(ApiResponse.ok(ready.get()));
        }
        var response =
                new DeferredResult<ResponseEntity<ApiResponse<ClaimResultView>>>(
                        ClaimResultWait.TIMEOUT_MILLIS);
        var envelope = ApiResponse.ok(ClaimResultWait.queued(claimId));
        var request =
                wait.request(
                        claimId,
                        userId,
                        includeVoucher,
                        value -> {
                            var body =
                                    new ApiResponse<>(
                                            envelope.code(),
                                            envelope.message(),
                                            value,
                                            envelope.traceId());
                            var builder =
                                    ResponseEntity.ok()
                                            .cacheControl(CacheControl.noStore().cachePrivate());
                            if (ClaimResultWait.pending(value.status()))
                                builder.header(HttpHeaders.RETRY_AFTER, "1");
                            response.setResult(builder.body(body));
                        },
                        response::setErrorResult);
        response.onTimeout(request::timedOut);
        response.onError(error -> request.close());
        response.onCompletion(request::close);
        if (inlineReady) request.startAfterCacheMiss();
        else request.start();
        return response;
    }
}
