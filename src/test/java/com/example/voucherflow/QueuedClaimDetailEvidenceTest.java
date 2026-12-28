package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import org.junit.jupiter.api.Test;

class QueuedClaimDetailEvidenceTest {
    private static final Instant EXPIRES = Instant.parse("2026-12-31T16:00:00.123Z");
    private static final long OBSERVED = EXPIRES.minusSeconds(30).toEpochMilli();

    @Test
    void verifiesOnlyTheLiveVoucherBoundToThePersistedOrderCampaignAndStore() {
        var owner =
                new QueuedClaimLoadCheck.Decision(
                        1,
                        "claim",
                        null,
                        "21",
                        "22",
                        0,
                        0,
                        true,
                        "23",
                        EXPIRES.toEpochMilli(),
                        "test-code");
        assertThat(
                        observed("21", "22", "24", "23", "UNUSED", "test-code")
                                .verify(owner, 24, OBSERVED))
                .isEqualTo("DETAIL_VERIFIED");
        assertThat(
                        observed("99", "22", "24", "23", "UNUSED", "test-code")
                                .verify(owner, 24, OBSERVED))
                .isEqualTo("DETAIL_MISMATCH");
        assertThat(
                        observed("21", "22", "24", "99", "UNUSED", "test-code")
                                .verify(owner, 24, OBSERVED))
                .isEqualTo("DETAIL_MISMATCH");
        assertThat(
                        observed("21", "22", "99", "23", "UNUSED", "test-code")
                                .verify(owner, 24, OBSERVED))
                .isEqualTo("DETAIL_MISMATCH");
        assertThat(
                        observed("21", "22", "24", "23", "UNUSED", "other-code")
                                .verify(owner, 24, OBSERVED))
                .isEqualTo("DETAIL_MISMATCH");
        assertThat(
                        observed("21", "22", "24", "23", "USED", "test-code")
                                .verify(owner, 24, OBSERVED))
                .isEqualTo("DETAIL_MISMATCH");
        assertThat(
                        observed("21", "22", "24", "23", "UNUSED", "test-code")
                                .verify(owner, 24, EXPIRES.toEpochMilli()))
                .isEqualTo("DETAIL_MISMATCH");
    }

    private static QueuedClaimLoadCheck.DetailObservation observed(
            String order,
            String voucher,
            String campaign,
            String store,
            String availability,
            String code) {
        return new QueuedClaimLoadCheck.DetailObservation(
                0L,
                "DETAIL_RECEIVED",
                order,
                voucher,
                campaign,
                store,
                availability,
                EXPIRES.toString(),
                code);
    }
}
