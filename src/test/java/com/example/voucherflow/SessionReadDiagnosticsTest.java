package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.QueuedClaimLoadCheck.Sample;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

class SessionReadDiagnosticsTest {
    private static final String READ = "1 5500000 HIT READ:MATCHED:5000000:1000000:3000000:1000000";
    private final SessionReadDiagnostics reads = new SessionReadDiagnostics();

    @Test
    void pairsPreControllerFailuresWithoutLeakingIdentifiersAndSeparatesWarmupRetries() {
        int first = submit(1000, 403, "403_FORBIDDEN");
        int retry = submit(1200, 202, "202_OK");
        reads.startWindow(2000);
        int next = submit(3000, 503, "503_RATE_LIMIT_UNAVAILABLE");
        int csrf = submit(3030, 403, "403_CSRF_INVALID");
        var logs =
                List.of(
                        line(next, READ),
                        line(first, "1 9000000 TIMEOUT READ:FAILED:8900000:0:0:0"),
                        line(retry, READ),
                        line(csrf, "0 0 NONE -"));
        var report = reads.report(logs);
        var warm = report.warmup().all();
        assertThat(warm.lookupAndClient())
                .isEqualTo(Map.of("TIMEOUT/403_FORBIDDEN", 1, "HIT/VALID_202", 1));
        assertThat(warm.calls()).isEqualTo(2);
        assertThat(warm.findById().p95Ms()).isEqualTo(9.0);
        var opening = report.opening().bySendSecond().get(1L);
        assertThat(opening.sent()).isEqualTo(2);
        assertThat(opening.lookupAndClient())
                .isEqualTo(Map.of("HIT/503_RATE_LIMIT_UNAVAILABLE", 1, "NONE/403_CSRF_INVALID", 1));
        assertThat(opening.findById().samples()).isOne();
        assertThat(new ObjectMapper().writeValueAsString(report))
                .doesNotContain("private", "sequence", "userId", "VF_SESSION_READ");
        reads.startWindow(20000);
        int other = submit(20000, 500, "private");
        var later = reads.report(logs);
        assertThat(other).isGreaterThan(csrf);
        assertThat(later.warmup()).isEqualTo(report.warmup());
        assertThat(later.opening().all().lookupAndClient())
                .isEqualTo(Map.of("NO_TRACE/HTTP_500", 1));
    }

    @Test
    void usesOnlyMatchedOperationsInAllThreeTimingDistributions() {
        reads.startWindow(5000);
        int a = submit(5000, 202, "202_OK");
        int b = submit(14999, 202, "202_OK");
        assertThat(reads.sequence(15000)).isZero();
        reads.record(reads.sequence(14999), sample(15000, 500, "private"));
        var report =
                reads.report(
                        List.of(
                                line(
                                        a,
                                        "2 11000000 HIT READ:MATCHED:5000000:1000000:3000000:1000000"
                                                + " EXISTS:MATCHED:7000000:1000000:1000000:5000000 RECEIPT_READ:MATCHED:3000000:0:1000000:2000000"),
                                line(
                                        b,
                                        "1 95000000 HIT READ:UNORDERED:92000000:0:0:0 EXISTS:NO_COMPLETION:8000000:0:0:0")));
        var window = report.opening();
        assertThat(window.bySendSecond()).containsOnlyKeys(0L, 9L);
        var read = window.all().operations().get("READ");
        assertThat(read.pairing()).isEqualTo(Map.of("MATCHED", 1, "UNORDERED", 1));
        assertThat(read.total().p95Ms()).isEqualTo(92.0);
        assertThat(read.pairedTotal().p95Ms()).isEqualTo(5.0);
        assertThat(read.beforeCommand().p95Ms()).isEqualTo(1.0);
        assertThat(read.commandToCallback().p95Ms()).isEqualTo(3.0);
        assertThat(read.callbackToReturn().p95Ms()).isEqualTo(1.0);
        assertThat(read.longestPart()).isEqualTo(Map.of("commandToCallback", 1));
        assertThat(window.all().operations().get("EXISTS").longestPart())
                .isEqualTo(Map.of("callbackToReturn", 1));
        assertThat(window.all().operations().get("RECEIPT_READ").callbackToReturn().p95Ms())
                .isEqualTo(2.0);
    }

    @Test
    void neverSilentlyCountsDuplicateMissingOrBrokenTimingsAsSuccess() {
        int a = submit(1000, 202, "202_OK");
        int b = submit(1000, 202, "202_OK");
        int c = submit(1000, 202, "202_OK");
        int d = submit(1000, 202, "202_OK");
        int e = submit(1000, 202, "202_OK");
        submit(1000, 202, "202_OK");
        var r =
                reads.report(
                                List.of(
                                        line(a, READ),
                                        line(a, READ),
                                        line(b, "1 5 HIT READ:MATCHED:4:2:2:2"),
                                        line(c, "1 5 HIT READ:MATCHED:4:9223372036854775807:1:3"),
                                        line(d, "1 5 HIT READ:NO_START:5:1:0:0"),
                                        line(e, "1 9 HIT private:MATCHED:9:4:3:2")))
                        .warmup()
                        .all();
        assertThat(r.lookupAndClient())
                .isEqualTo(
                        Map.of(
                                "DUPLICATE/VALID_202",
                                1,
                                "MALFORMED/VALID_202",
                                4,
                                "NO_TRACE/VALID_202",
                                1));
        assertThat(r.operations()).isEmpty();
    }

    private int submit(long start, int status, String code) {
        int sequence = reads.sequence(start);
        reads.record(sequence, sample(start, status, code));
        return sequence;
    }

    private static Sample sample(long start, int status, String code) {
        return new Sample(
                null,
                42,
                100,
                start,
                start + 1,
                status,
                status == 202,
                code,
                null,
                "private-claim",
                "private-ticket",
                null,
                1,
                1,
                2);
    }

    private static String line(int id, String observation) {
        return "private-prefix VF_SESSION_READ " + id + " " + observation;
    }
}
