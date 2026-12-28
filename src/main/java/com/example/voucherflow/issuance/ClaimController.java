package com.example.voucherflow.issuance;

import com.example.voucherflow.campaign.CampaignReadService;
import com.example.voucherflow.campaign.model.CampaignPhase;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.common.ApiResponse;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.identity.CurrentUser;
import com.example.voucherflow.identity.InboxSession;
import com.example.voucherflow.infrastructure.DirectClaimTiming;
import com.example.voucherflow.infrastructure.HttpObservation;
import com.example.voucherflow.protection.AdmissionException;
import com.example.voucherflow.protection.ClaimAdmissionService;
import com.example.voucherflow.queue.ClaimCommand;
import com.example.voucherflow.queue.ClaimDecisions;
import com.example.voucherflow.queue.ClaimInboxAdmission;
import com.example.voucherflow.queue.ClaimIngressTiming;
import com.example.voucherflow.queue.ClaimIngressTiming.Stage;
import com.example.voucherflow.queue.ClaimQueueGateway;
import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.Optional;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class ClaimController {
    private final ClaimService service;
    private final ClaimAdmissionService admission;
    private final CampaignReadService campaigns;
    private final CurrentUser user;
    private final ClaimQueueGateway queue;
    private final ClaimDecisions decisions;
    private final ClaimInboxAdmission inbox;

    @Value("${voucherflow.gateway.static:false}")
    private boolean staticGateway;

    @Value("${voucherflow.runtime.role:store}")
    private String role;

    public ClaimController(
            ClaimService service,
            ClaimAdmissionService admission,
            CampaignReadService campaigns,
            CurrentUser user,
            ClaimQueueGateway queue,
            ClaimDecisions decisions,
            ClaimInboxAdmission inbox) {
        this.service = service;
        this.admission = admission;
        this.campaigns = campaigns;
        this.user = user;
        this.queue = queue;
        this.decisions = decisions;
        this.inbox = inbox;
    }

    @PostMapping("/api/campaigns/{id}/claim")
    public ResponseEntity<?> claim(@PathVariable long id) {
        ClaimIngressTiming.mark(Stage.CONTROLLER);
        long userId = user.requireUserId();
        var route = campaigns.claimRoute(id);
        // Explicit hot URLs must not move direct or Broker traffic onto the hot API.
        if (staticGateway
                && "hot".equals(role)
                && (route.mode() != ClaimMode.QUEUED
                        || route.dispatch() != ClaimDispatch.SQL_INBOX)) {
            throw new BusinessException(ErrorCode.NOT_FOUND);
        }
        try {
            return claim(id, userId, route);
        } catch (AdmissionException rejected) {
            if (route.mode() == ClaimMode.DIRECT) {
                admission.recordDirectRejection(route.fulfillmentMode(), rejected);
            }
            throw rejected;
        }
    }

    private ResponseEntity<?> claim(long id, long userId, CampaignReadService.ClaimRoute route) {
        ClaimMode mode = route.mode();
        boolean sqlInbox = route.dispatch() == ClaimDispatch.SQL_INBOX;
        HttpObservation.claim(mode == ClaimMode.QUEUED, sqlInbox);
        if (mode == ClaimMode.QUEUED) ClaimIngressTiming.identify(id, userId);
        ClaimIngressTiming.mark(Stage.MODE_READY);
        HttpObservation.admissionStarted();
        String snapshot;
        try {
            String detailKey = mode == ClaimMode.QUEUED ? campaigns.detailCacheKey(id) : null;
            if (sqlInbox
                    && mode == ClaimMode.QUEUED
                    && InboxSession.saturated()
                    && !inbox.sealed(id)) {
                admission.check(userId, id, mode, detailKey);
                throw AdmissionException.throttled(1000, "sql_ingress");
            }
            snapshot =
                    sqlInbox && mode == ClaimMode.QUEUED && !inbox.sealed(id)
                            ? admission.checkSql(userId, id, detailKey)
                            : admission.check(userId, id, mode, detailKey);
        } catch (AdmissionException rejected) {
            HttpObservation.admissionDecided();
            ClaimIngressTiming.mark(Stage.ADMITTED);
            if (mode != ClaimMode.QUEUED || rejected.status() != 429) throw rejected;
            if (sqlInbox) {
                if (!inbox.recoverAfterThrottle(id, userId)) return rejected.toResponse();
                return accepted(queue.inboxReceipt(ClaimCommand.idFor(id, userId), userId), true);
            }
            return accepted(queue.previous(id, userId).orElseThrow(() -> rejected), false);
        }
        HttpObservation.admissionDecided();
        ClaimIngressTiming.mark(Stage.ADMITTED);
        if (mode == ClaimMode.QUEUED) {
            var activity =
                    snapshot == null
                            ? campaigns.detail(id)
                            : campaigns.admittedDetail(id, snapshot);
            ClaimIngressTiming.mark(Stage.DETAIL_READY);
            if (activity.phase() != CampaignPhase.CLAIMABLE) {
                var previous = decisions.find(ClaimCommand.idFor(id, userId), userId);
                if (previous.isPresent()) {
                    if ("QUEUED".equals(previous.get().status())) {
                        return accepted(
                                queue.inboxReceipt(ClaimCommand.idFor(id, userId), userId),
                                sqlInbox);
                    }
                    return ResponseEntity.ok(ApiResponse.ok(previous.get()));
                }
                var pending = previousReceipt(id, userId, sqlInbox);
                if (pending.isPresent()) return accepted(pending.get(), sqlInbox);
                throw new BusinessException(
                        switch (activity.phase()) {
                            case NOT_STARTED -> ErrorCode.CAMPAIGN_NOT_STARTED;
                            case DISABLED -> ErrorCode.CAMPAIGN_DISABLED;
                            default -> ErrorCode.CAMPAIGN_ENDED;
                        });
            }
            if (sqlInbox) {
                InboxSession.renewBeforeAdmission();
                ClaimIngressTiming.mark(Stage.INBOX_START);
                var claimId = inbox.submit(id, userId);
                ClaimIngressTiming.mark(Stage.INBOX_COMMITTED);
                var response = accepted(queue.inboxReceipt(claimId, userId), true);
                ClaimIngressTiming.responseBuilt();
                return response;
            }
            return accepted(queue.submit(id, userId, activity.claimEngineVersion()), false);
        }
        var result = DirectClaimTiming.observe(route.fulfillmentMode(), () -> service.claim(id));
        int status = result.replayed() ? 200 : result.fulfillmentStatus().isTerminal() ? 201 : 202;
        return ResponseEntity.status(status).body(ApiResponse.ok(result));
    }

    private Optional<ClaimQueueGateway.Submission> previousReceipt(
            long campaignId, long userId, boolean sqlInbox) {
        if (!sqlInbox) return queue.previous(campaignId, userId);
        if (!inbox.previouslyAccepted(campaignId, userId)) return Optional.empty();
        return Optional.of(queue.inboxReceipt(ClaimCommand.idFor(campaignId, userId), userId));
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    record GatewayReceipt(
            String claimId, String status, String ticket, String statusUrl, String resultWaitUrl) {
        static GatewayReceipt from(ClaimQueueGateway.Receipt receipt, boolean sql) {
            String path = (sql ? "/hot" : "") + "/api/me/claims/" + receipt.claimId();
            return new GatewayReceipt(
                    receipt.claimId(),
                    receipt.status(),
                    receipt.ticket(),
                    path,
                    receipt.resultWaitUrl() == null ? null : path + "/wait");
        }
    }

    private ResponseEntity<?> accepted(ClaimQueueGateway.Submission submission, boolean sql) {
        if (staticGateway) {
            return ResponseEntity.accepted()
                    .header("Retry-After", Integer.toString(submission.retryAfterSeconds()))
                    .header("Cache-Control", "no-store")
                    .body(ApiResponse.ok(GatewayReceipt.from(submission.receipt(), sql)));
        }
        return ResponseEntity.accepted()
                .header("Retry-After", Integer.toString(submission.retryAfterSeconds()))
                .body(ApiResponse.ok(submission.receipt()));
    }
}
