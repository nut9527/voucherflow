package com.example.voucherflow.queue;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;

@ConfigurationProperties("voucherflow.messaging")
@Validated
public record ClaimQueueProperties(
        @DefaultValue("false") boolean enabled,
        @DefaultValue("true") boolean consumerEnabled,
        @DefaultValue("127.0.0.1:8081") String endpoints,
        @DefaultValue("false") boolean tls,
        @DefaultValue("") String accessKey,
        @DefaultValue("") String secretKey,
        @DefaultValue("") String ticketSecret,
        @DefaultValue("4") @Min(1) @Max(32) int consumerThreads,
        @DefaultValue("80") @Min(1) int workerRate,
        @DefaultValue("80") @Min(1) int serviceRate,
        @DefaultValue("40s") Duration queueBudget,
        @DefaultValue("3s") Duration requestTimeout) {
    public ClaimQueueProperties {
        if (enabled && ticketSecret.getBytes(StandardCharsets.UTF_8).length < 32) {
            throw new IllegalArgumentException("VF_CLAIM_TICKET_SECRET requires at least 32 bytes");
        }
        if (!queueBudget.isPositive() || !requestTimeout.isPositive()) {
            throw new IllegalArgumentException("Claim queue timeouts must be positive");
        }
    }
}
