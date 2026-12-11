package com.example.voucherflow.issuance;

import java.util.Optional;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import com.example.voucherflow.campaign.CampaignReadService;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.CampaignPhase;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.common.ApiResponse;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.identity.CurrentUser;
import com.example.voucherflow.protection.AdmissionException;
import com.example.voucherflow.protection.ClaimAdmissionService;
import com.example.voucherflow.queue.ClaimCommand;
import com.example.voucherflow.queue.ClaimDecisions;
import com.example.voucherflow.queue.ClaimInboxAdmission;
import com.example.voucherflow.queue.ClaimIngressTiming;
import com.example.voucherflow.queue.ClaimIngressTiming.Stage;
import com.example.voucherflow.queue.ClaimQueueGateway;

@RestController
public class ClaimController {
    private final ClaimService service;
    private final ClaimAdmissionService admission;
    private final CampaignReadService campaigns;
    private final CurrentUser user;
    private final ClaimQueueGateway queue;
    private final ClaimDecisions decisions;
    private final ClaimInboxAdmission inbox;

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
        ClaimMode mode = route.mode();
        boolean sqlInbox = route.dispatch() == ClaimDispatch.SQL_INBOX;
        if (mode == ClaimMode.QUEUED) ClaimIngressTiming.identify(id, userId);
        ClaimIngressTiming.mark(Stage.MODE_READY);
        String snapshot;
        try {
            snapshot = admission.check(userId, id, mode, mode == ClaimMode.QUEUED ? campaigns.detailCacheKey(id) : null);
        } catch (AdmissionException rejected) {
            ClaimIngressTiming.mark(Stage.ADMITTED);
            if (mode != ClaimMode.QUEUED || rejected.status() != 429) throw rejected;
            return accepted(previousReceipt(id, userId, sqlInbox).orElseThrow(() -> rejected));
        }
        ClaimIngressTiming.mark(Stage.ADMITTED);
        if (mode == ClaimMode.QUEUED) {
            var activity = snapshot == null ? campaigns.detail(id) : campaigns.admittedDetail(id, snapshot);
            ClaimIngressTiming.mark(Stage.DETAIL_READY);
            if (activity.phase() != CampaignPhase.CLAIMABLE) {
                var previous = decisions.find(ClaimCommand.idFor(id, userId), userId);
                if (previous.isPresent()) {
                    if (sqlInbox && "QUEUED".equals(previous.get().status())) {
                        return accepted(queue.inboxReceipt(ClaimCommand.idFor(id, userId), userId));
                    }
                    return ResponseEntity.ok(ApiResponse.ok(previous.get()));
                }
                var pending = previousReceipt(id, userId, sqlInbox);
                if (pending.isPresent()) return accepted(pending.get());
                throw new BusinessException(
                        switch (activity.phase()) {
                            case NOT_STARTED -> ErrorCode.CAMPAIGN_NOT_STARTED;
                            case DISABLED -> ErrorCode.CAMPAIGN_DISABLED;
                            default -> ErrorCode.CAMPAIGN_ENDED;
                        });
            }
            if (sqlInbox) {
                ClaimIngressTiming.mark(Stage.INBOX_START);
                var claimId = inbox.submit(id, userId);
                ClaimIngressTiming.mark(Stage.INBOX_COMMITTED);
                return accepted(queue.inboxReceipt(claimId, userId));
            }
            return accepted(queue.submit(id, userId, activity.claimEngineVersion()));
        }
        var result = service.claim(id);
        int status = result.replayed() ? 200 : result.fulfillmentStatus().isTerminal() ? 201 : 202;
        return ResponseEntity.status(status).body(ApiResponse.ok(result));
    }

    private Optional<ClaimQueueGateway.Submission> previousReceipt(long campaignId, long userId, boolean sqlInbox) {
        if (!sqlInbox) return queue.previous(campaignId, userId);
        if (!inbox.previouslyAccepted(campaignId, userId)) return Optional.empty();
        return Optional.of(queue.inboxReceipt(ClaimCommand.idFor(campaignId, userId), userId));
    }

    private ResponseEntity<?> accepted(ClaimQueueGateway.Submission submission) {
        return ResponseEntity.accepted()
                .header("Retry-After", Integer.toString(submission.retryAfterSeconds()))
                .body(ApiResponse.ok(submission.receipt()));
    }
}
