package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class StoreClaimDiagnosticsTest {
    @Test
    void matchesSlowAndRejectedCallsWithoutCountingThemTwice(@TempDir Path dir) throws IOException {
        Path log =
                Files.writeString(
                        dir.resolve("store.log"),
                        """
                prefix VF_DIRECT_CLAIM 101 direct ok 1 100000000 10 95000000 1 1
                prefix VF_DIRECT_STAGE_NS 101 direct ok 1 100000000 10 95000000 1 1 7 2 0 1 2 3 4 5 6 7 90000000 8 25
                VF_DIRECT_STAGE_NS 102 direct rejected 5000000 0 0 0 0 0 -1 -1 0 0 0 0 0 0 0 0 0 0 -1
                VF_DIRECT_STAGE_NS 103 direct ok 0 1 1 1 1 1 1 0 0 0 0 0 0 0 0 0 1 0 25
                """);
        var report = StoreClaimDiagnostics.report(log, 100, 103);
        var detail = (StoreClaimDiagnostics.Stages) report.get("directStages");
        assertThat(((StoreClaimDiagnostics.Summary) report.get("direct")).ok()).isOne();
        assertThat(detail.traces()).isEqualTo(2);
        assertThat(detail.ok()).isOne();
        assertThat(detail.peakActive()).isEqualTo(7);
        assertThat(detail.peakWaiting()).isEqualTo(2);
        assertThat(detail.timings().get("commit").p95Ms()).isEqualTo(90);
        assertThat(detail.slowOrFailed()).hasSize(2);
        assertThat(detail.slowOrFailed().getFirst().firstConnectionId()).isEqualTo(25);
        assertThat(detail.slowOrFailed().getLast().offsetMs()).isEqualTo(2);
    }

    @Test
    void separatesFailuresByFlowAndUsesHalfOpenRequestStartWindow(@TempDir Path dir)
            throws IOException {
        Path log =
                Files.writeString(
                        dir.resolve("store.log"),
                        """
                VF_DIRECT_CLAIM 999 direct error 0 0 0 0 0 0
                prefix DEBUG vf.load.directClaim : VF_DIRECT_CLAIM 1000 direct ok 1000 15000000 4000000 13000000 3 2
                VF_DIRECT_CLAIM 1001 direct rejected 5100000 0 0 0 0 0
                VF_DIRECT_CLAIM 1002 direct error 1000 99000000 9000000 90000000 1 1
                VF_DIRECT_CLAIM 1003 direct ok 0 0 0 0 0 0
                VF_DIRECT_CLAIM 1004 supplier rejected 2000000 0 0 0 0 0
                VF_DIRECT_CLAIM 1005 supplier ok 0 1000000 1000000 1000000 1 1
                unrelated
                VF_DIRECT_CLAIM 1000 direct ok 1
                """);
        var report = StoreClaimDiagnostics.report(log, 1000, 1005);
        var direct = (StoreClaimDiagnostics.Summary) report.get("direct");
        assertThat(direct.ok()).isEqualTo(2);
        assertThat(direct.rejected()).isOne();
        assertThat(direct.errors()).isOne();
        assertThat(direct.permitWait().p95Ms()).isEqualTo(0.001);
        assertThat(direct.permitHeld().samples()).isOne();
        assertThat(direct.permitHeld().maxMs()).isEqualTo(15.0);
        assertThat(direct.longestHoldStartOffsetMs()).isZero();
        assertThat(direct.rejectedWait().maxMs()).isEqualTo(5.1);
        assertThat(direct.acquires()).isEqualTo(3);
        assertThat(direct.attempts()).isEqualTo(2);
        assertThat(direct.acquire().samples()).isOne();
        assertThat(direct.acquire().p95Ms()).isEqualTo(4.0);
        assertThat(direct.transaction().maxMs()).isEqualTo(13.0);
        var supplier = (StoreClaimDiagnostics.Summary) report.get("supplier");
        assertThat(supplier.rejected()).isOne();
        assertThat(supplier.ok()).isZero();
        assertThat(supplier.permitHeld().p99Ms()).isNull();
        assertThat(supplier.longestHoldStartOffsetMs()).isNull();
    }

    @Test
    void reportsNearestRankAndOffsetOfLongestHold(@TempDir Path dir) throws IOException {
        var lines = new StringBuilder();
        for (int i = 100; i > 0; i--) {
            lines.append(
                    "VF_DIRECT_CLAIM %d supplier ok 0 %d 0 0 0 0%n"
                            .formatted(500 + i, i * 1_000_000));
        }
        Path log = Files.writeString(dir.resolve("store.log"), lines);
        var supplier =
                (StoreClaimDiagnostics.Summary)
                        StoreClaimDiagnostics.report(log, 500, 601).get("supplier");
        assertThat(supplier.permitHeld())
                .isEqualTo(new StoreClaimDiagnostics.Timings(100, 95.0, 99.0, 100.0));
        assertThat(supplier.longestHoldStartOffsetMs()).isEqualTo(100);
        assertThat(supplier.transaction().samples()).isZero();
    }
}
