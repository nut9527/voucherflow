package com.example.voucherflow.protection;

import jakarta.validation.constraints.Min;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties("voucherflow.sql-admission")
public record SqlAdmissionProperties(
        @DefaultValue("OFF") Mode mode,
        @DefaultValue("720") @Min(1) int maxRate,
        @DefaultValue("144") @Min(1) int burst) {
    public enum Mode {
        OFF,
        OBSERVE,
        ENFORCE
    }
}
