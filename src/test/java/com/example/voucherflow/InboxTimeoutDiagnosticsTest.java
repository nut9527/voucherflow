package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.queue.ClaimCommand;
import java.util.List;
import org.junit.jupiter.api.Test;

class InboxTimeoutDiagnosticsTest {
    @Test
    void joinsLateDecisionsWithoutAReceiptAndKeepsWithdrawalsSeparate() {
        var tracker = new InboxTimeoutDiagnostics();
        String taken = ClaimCommand.idFor(9, 1).toString();
        String withdrawn = ClaimCommand.idFor(9, 2).toString();
        tracker.accept("sample VF_INBOX_TIMEOUT 111 " + taken + " false");
        tracker.accept("sample VF_INBOX_TIMEOUT 112 " + withdrawn + " true");
        tracker.accept("sample VF_INBOX_TIMEOUT 113 " + ClaimCommand.idFor(8, 1) + " true");
        tracker.batch(List.of(taken), 120, 5_000_000L, 2, "ok");
        tracker.batch(List.of(taken), 100, -1, 1, "deadlock");
        var result =
                tracker.report(9, List.of(unknown(1, "order", "voucher"), unknown(2, null, null)));
        assertThat(result).hasSize(2);
        assertThat(result.getFirst().withdrawn()).isFalse();
        assertThat(result.getFirst().accepted()).isFalse();
        assertThat(result.getFirst().hasVoucher()).isTrue();
        assertThat(result.getFirst().attempts())
                .extracting(InboxTimeoutDiagnostics.Attempt::outcome)
                .containsExactly("deadlock", "ok");
        assertThat(result.getLast().withdrawn()).isTrue();
        assertThat(result.getLast().attempts()).isEmpty();
        assertThat(result.getLast().hasOrder()).isFalse();
    }

    private ClaimDeliveryEvidence.Arrival unknown(long user, String order, String voucher) {
        return new ClaimDeliveryEvidence.Arrival(
                user,
                null,
                1,
                2L,
                119L,
                503,
                "RESULT_UNKNOWN",
                false,
                order,
                voucher,
                false,
                null,
                null,
                0,
                1L,
                null,
                null,
                "DETAIL_NOT_OBSERVED",
                null,
                null,
                null,
                null);
    }
}
