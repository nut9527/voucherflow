package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.ApplicationAudit.Detail;
import com.example.voucherflow.ApplicationAudit.Facts;
import com.example.voucherflow.QueuedClaimLoadCheck.Event;
import com.example.voucherflow.QueuedClaimLoadCheck.Sample;
import com.example.voucherflow.queue.ClaimCommand;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

class ApplicationAuditTest {
    private static final long CAMPAIGN = 42;

    @Test
    void distinguishesUnconfirmedFromThrottledAndKeepsIdentityOutOfReport() {
        var samples = List.of(sample(0, 202), sample(1, 403), sample(2, 429), sample(3, 503));
        var report = ApplicationAudit.summarize(CAMPAIGN, samples, Map.of(70000L, issued(0)));
        assertThat(report.integrityAlerts()).isZero();
        assertThat(report.counts())
                .containsExactlyInAnyOrderEntriesOf(
                        Map.of("ISSUED", 1, "UNCONFIRMED_NO_ROW", 2, "LIMITED_NO_ROW", 1));
        assertThat(report.statusCounts()).containsEntry(403, 1).containsEntry(503, 1);
        assertThat(report.details()).extracting(Detail::sequence).containsExactly(2, 3, 4);
        assertThat(report.details())
                .noneMatch(d -> d.inbox() || d.decision() || d.order() || d.voucher());
        assertThat(new ObjectMapper().writeValueAsString(report))
                .doesNotContain("7000", "secret-ticket", id(0), id(1));
    }

    @Test
    void flagsMissingAcceptedRejectedWithRowsAndUnplannedUsers() {
        var samples = List.of(sample(0, 202), sample(1, 503), sample(2, 429), sample(3, 202));
        var brokenOrder = new Facts(id(3), "DONE", id(3), null, 1L, 1L, 2L, true);
        var report =
                ApplicationAudit.summarize(
                        CAMPAIGN,
                        samples,
                        Map.of(
                                70001L,
                                issued(1),
                                70002L,
                                issued(2),
                                70003L,
                                brokenOrder,
                                70004L,
                                issued(4)));
        assertThat(report.orphanUsers()).isOne();
        assertThat(report.integrityAlerts()).isEqualTo(5);
        assertThat(report.details())
                .extracting(Detail::outcome)
                .containsExactly(
                        "RECEIPT_MISSING_DB",
                        "ISSUED_WITHOUT_RECEIPT",
                        "UNEXPECTED_DB_ROW",
                        "INCONSISTENT_DB");
        assertThat(report.details().get(1).matchedIssue()).isTrue();
        assertThat(report.details().get(3).matchedIssue()).isFalse();
    }

    @Test
    void distinguishesPendingAndOrphanedVoucherFromNoEvidence() {
        var samples = List.of(sample(0, 503), sample(1, 403), sample(2, 202));
        var pending = new Facts(id(0), "PENDING", null, null, null, null, null, false);
        var voucherOnly = new Facts(null, null, null, null, null, null, 1L, false);
        var report =
                ApplicationAudit.summarize(
                        CAMPAIGN,
                        samples,
                        Map.of(70000L, pending, 70001L, voucherOnly, 70002L, issued(3)));
        assertThat(report.integrityAlerts()).isEqualTo(3);
        assertThat(report.details())
                .extracting(Detail::outcome)
                .containsExactly("PENDING", "INCONSISTENT_DB", "INCONSISTENT_DB");
        assertThat(report.details().get(1).voucher()).isTrue();
        assertThat(report.details().get(2).matchedClaim()).isFalse();
    }

    private static String id(int index) {
        return ClaimCommand.idFor(CAMPAIGN, 70000L + index).toString();
    }

    private static Facts issued(int index) {
        long order = 80000L + index;
        return new Facts(id(index), "DONE", id(index), null, order, order, order, true);
    }

    private static Sample sample(int index, int status) {
        return new Sample(
                new Event("queued", index, 0),
                70000L + index,
                0,
                0,
                0,
                status,
                status == 202,
                "response",
                null,
                status == 202 ? id(index) : null,
                "secret-ticket",
                null,
                0,
                0,
                0);
    }
}
