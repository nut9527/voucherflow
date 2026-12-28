package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.BindException;
import java.net.ConnectException;
import java.util.List;
import org.junit.jupiter.api.Test;

class ClientTransportDiagnosticsTest {
    @Test
    void recognizesTruncatedRepliesWithoutRecordingTheEndpoint() {
        var error =
                new java.io.IOException(
                        "HTTP/1.1 header parser received no bytes from private address");
        error.initCause(new java.io.EOFException());
        assertThat(ClientTransportDiagnostics.classify(error))
                .isEqualTo("IOException/EOFException/NO_RESPONSE_HEADERS");
    }

    @Test
    void incompleteResponseCountsHeadersAndFailureButNoSuccessfulBody() {
        var clock = new QueuedClaimLoadCheck.ClientClock(0, 0);
        var peer = new CommitClockEvidence.Bounds(true, "test", 3, 1, 1, 1, 0L, 0L);
        try (var d = new ClientTransportDiagnostics(0, clock, 0)) {
            var x = d.begin("POST", 1);
            x.headers = 1_000_001;
            x.marker = "reuse 1";
            x.finish(
                    3_000_001,
                    new java.io.IOException(
                            "fixed content-length: private details", new java.io.EOFException()));
            var post = d.report(peer).bySecond().get(0L).get("POST");
            assertThat(post.errors())
                    .containsEntry("IOException/EOFException/INCOMPLETE_RESPONSE", 1);
            assertThat(post.toHeadersMs().p95Ms()).isOne();
            assertThat(post.headersToBodyMs().samples()).isZero();
            assertThat(post.failureMs().p95Ms()).isEqualTo(3);
            assertThat(post.reuse()).isOne();
        }
    }

    @Test
    void splitsFirstAndReusedConnectionsAndKeepsFailuresInTheStartSecond() {
        var clock = new QueuedClaimLoadCheck.ClientClock(0, 0);
        var peer = new CommitClockEvidence.Bounds(true, "fixture", 3, 1, 1, 1, -2L, 2L);
        try (var d = new ClientTransportDiagnostics(1_000_000_000L, clock, 0)) {
            var first = d.begin("POST", 1_000_000_000L);
            var reused = d.begin("POST", 1_001_000_000L);
            first.marker = "first 1010";
            reused.marker = "reuse 1005";
            first.headers = 1_022_000_000L;
            first.finish(1_024_000_000L, null);
            reused.finish(1_041_000_000L, null);
            var refused = new ConnectException();
            refused.initCause(new BindException("Address already in use: private details"));
            d.begin("POST", 1_999_000_000L).finish(2_002_000_000L, refused);
            d.begin("GET", 2_005_000_000L).finish(2_050_000_000L, null);
            var report = d.report(peer);
            var post = report.bySecond().get(0L).get("POST");
            assertThat(
                            List.of(
                                    post.sent(),
                                    post.first(),
                                    post.reuse(),
                                    post.withoutMarker(),
                                    post.peakHotInFlightAtStart()))
                    .containsExactly(3, 1, 1, 1, 2);
            assertThat(post.firstToEntryUpperMs().p95Ms()).isEqualTo(13);
            assertThat(post.reuseToEntryUpperMs().p95Ms()).isEqualTo(7);
            assertThat(post.toHeadersMs().p95Ms()).isEqualTo(22);
            assertThat(post.headersToBodyMs().p95Ms()).isEqualTo(2);
            assertThat(post.failureMs().p95Ms()).isEqualTo(3);
            assertThat(post.errors()).containsEntry("ConnectException/BindException/IN_USE", 1);
            assertThat(report.bySecond().get(1L).get("GET").sent()).isOne();
            assertThat(report.toString()).doesNotContain("private");
        }
    }

    @Test
    void invalidClockLeavesCrossClockLatencyUnsetButPreservesReuseAndHeaderTiming() {
        var clock = new QueuedClaimLoadCheck.ClientClock(0, 0);
        try (var d = new ClientTransportDiagnostics(0, clock, 0)) {
            var x = d.begin("GET", 1);
            x.marker = "reuse 111";
            x.headers = 1_000_001;
            x.finish(2_000_001, null);
            var missing = new CommitClockEvidence.Bounds(false, "test", 0, 0, 0, 0, null, null);
            var get = d.report(missing).bySecond().get(0L).get("GET");
            assertThat(get.reuse()).isOne();
            assertThat(get.reuseToEntryUpperMs().p95Ms()).isNull();
            assertThat(get.toHeadersMs().p95Ms()).isEqualTo(1);
        }
    }
}
