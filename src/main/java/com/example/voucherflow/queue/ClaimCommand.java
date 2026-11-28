package com.example.voucherflow.queue;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

public record ClaimCommand(long campaignId, long userId, Instant submittedAt) {
    public ClaimCommand {
        if (campaignId <= 0 || userId <= 0 || submittedAt == null) {
            throw new IllegalArgumentException("Invalid claim command");
        }
    }

    public UUID claimId() {
        return idFor(campaignId, userId);
    }

    public static UUID idFor(long campaignId, long userId) {
        return UUID.nameUUIDFromBytes(
                ("claim:" + campaignId + ":" + userId).getBytes(StandardCharsets.UTF_8));
    }
}
