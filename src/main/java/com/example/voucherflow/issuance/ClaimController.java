package com.example.voucherflow.issuance;

import com.example.voucherflow.campaign.CampaignReadService;
import com.example.voucherflow.campaign.model.CampaignPhase;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.common.ApiResponse;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.identity.CurrentUser;
import com.example.voucherflow.protection.ClaimAdmissionService;
import com.example.voucherflow.queue.ClaimCommand;
import com.example.voucherflow.queue.ClaimDecisions;
import com.example.voucherflow.queue.ClaimQueueGateway;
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

    public ClaimController(
            ClaimService service,
            ClaimAdmissionService admission,
            CampaignReadService campaigns,
            CurrentUser user,
            ClaimQueueGateway queue,
            ClaimDecisions decisions) {
        this.service = service;
        this.admission = admission;
        this.campaigns = campaigns;
        this.user = user;
        this.queue = queue;
        this.decisions = decisions;
    }

    @PostMapping("/api/campaigns/{id}/claim")
    public ResponseEntity<?> claim(@PathVariable long id) {
        admission.check(id);
        if (campaigns.claimMode(id) == ClaimMode.QUEUED) {
            var activity = campaigns.detail(id);
            long userId = user.requireUserId();
            if (activity.phase() != CampaignPhase.CLAIMABLE) {
                var previous = decisions.find(ClaimCommand.idFor(id, userId), userId);
                if (previous.isPresent()) return ResponseEntity.ok(ApiResponse.ok(previous.get()));
                throw new BusinessException(
                        switch (activity.phase()) {
                            case NOT_STARTED -> ErrorCode.CAMPAIGN_NOT_STARTED;
                            case DISABLED -> ErrorCode.CAMPAIGN_DISABLED;
                            default -> ErrorCode.CAMPAIGN_ENDED;
                        });
            }
            return ResponseEntity.accepted()
                    .header("Retry-After", "1")
                    .body(ApiResponse.ok(queue.submit(id, userId)));
        }
        var result = service.claim(id);
        int status = result.replayed() ? 200 : result.fulfillmentStatus().isTerminal() ? 201 : 202;
        return ResponseEntity.status(status).body(ApiResponse.ok(result));
    }
}
