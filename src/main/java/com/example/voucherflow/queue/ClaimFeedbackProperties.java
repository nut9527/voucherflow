package com.example.voucherflow.queue;

import jakarta.validation.constraints.Min;
import java.util.Set;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties("voucherflow.messaging.feedback")
public record ClaimFeedbackProperties(
        @DefaultValue("OBSERVE") Mode mode,
        Set<Long> campaigns,
        @DefaultValue("320") @Min(4) int maxRate) {
    public enum Mode {
        FIXED,
        OBSERVE,
        ENFORCE
    }

    public ClaimFeedbackProperties {
        campaigns = campaigns == null ? Set.of() : Set.copyOf(campaigns);
    }

    boolean enforces(long campaignId) {
        return mode == Mode.ENFORCE && campaigns.contains(campaignId);
    }
}
