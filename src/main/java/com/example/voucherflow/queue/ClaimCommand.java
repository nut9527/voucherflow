package com.example.voucherflow.queue;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

public record ClaimCommand(
        long campaignId, long userId, Instant submittedAt, Integer engineVersion) {
    public static final int COUNTER = 1;
    public static final int UNIT_POOL = 2;

    public ClaimCommand(long campaignId, long userId, Instant submittedAt) {
        this(campaignId, userId, submittedAt, COUNTER);
    }

    public ClaimCommand {
        // 历史消息没有版本字段。
        if (engineVersion == null || engineVersion == 0) engineVersion = COUNTER;
        if (campaignId <= 0 || userId <= 0 || submittedAt == null) {
            throw new IllegalArgumentException("Invalid claim command");
        }
        if (engineVersion != COUNTER && engineVersion != UNIT_POOL) {
            throw new IllegalArgumentException("Invalid claim engine version");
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
