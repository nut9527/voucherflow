package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.ObjectMapper;

class QueuedIngressDiagnosticsTest {
    private static final String BEFORE = "1 1 2 3 1 0 3 1 1 1 0 ";
    private static final String AFTER = "1 1 6 0 0 0 1 1 0 0 0 ";
    private static final String EMPTY = "0 ".repeat(11);
    private static final String RECEIPT = "VF_RECEIPT_NS 1 2 3 4 5 6 7 8 9 45 1 1 2 ";
    private static final String SQL_ROUTE =
            "VF_CLAIM_ROUTE 3 8 202 [102, 103, 104, 110, 111, 0, 0, 0, 0, 151, 112, 130, 0, 0, 0, 0]";

    @Test
    void readsResourceSamplesWithoutApplyingTheDockerOffsetToTheStore(@TempDir Path directory)
            throws IOException {
        var store = directory.resolve("queued-store-api.log");
        var hot = directory.resolve("queued-hot-api.log");
        for (var file : List.of(store, hot)) {
            Files.writeString(
                    file,
                    """
                    ignored
                    sample VF_LOAD_RESOURCES 1 {}
                    sample VF_LOAD_RESOURCES 10000 {"gcMs":42}
                    """);
        }
        var clock = new CommitClockEvidence.Bounds(true, "docker-redis-time", 3, 1, 1, 1, 10L, 14L);
        var host = new CommitClockEvidence.Bounds(true, "client-host", 3, 1, 1, 1, -3L, -1L);
        var report =
                QueuedIngressDiagnostics.resources(
                                List.of(store, hot), 10000, 30000, clock, host, new ObjectMapper())
                        .opening();
        var samples = report.get("queued-hot-api.log");
        assertThat(samples).hasSize(1);
        assertThat(samples.getFirst().relativeMs()).isEqualTo(12);
        assertThat(samples.getFirst().metrics().path("gcMs").asInt()).isEqualTo(42);
        assertThat(report.get("queued-store-api.log").getFirst().relativeMs()).isEqualTo(-2);

        var missing =
                new CommitClockEvidence.Bounds(false, "docker-redis-time", 0, 0, 0, 0, null, null);
        var unaligned =
                QueuedIngressDiagnostics.resources(
                        List.of(store, hot), 10000, 30000, missing, host, new ObjectMapper());
        assertThat(unaligned.samples().get("queued-hot-api.log")).isEmpty();
        assertThat(unaligned.coverage().get("queued-hot-api.log").clockValid()).isFalse();
        assertThat(unaligned.samples().get("queued-store-api.log")).hasSize(1);
    }

    @Test
    void keepsLateStallsAndDrainSeparateFromTheOpeningAndCountsSamplingGaps(@TempDir Path directory)
            throws IOException {
        var log = directory.resolve("queued-hot-api.log");
        Files.writeString(
                log,
                """
                VF_LOAD_RESOURCES 7999 {}
                VF_LOAD_RESOURCES 8000 {}
                VF_LOAD_RESOURCES 22000 {}
                VF_LOAD_RESOURCES 26000 {}
                VF_LOAD_RESOURCES 63000 {}
                VF_LOAD_RESOURCES 70900 {}
                VF_LOAD_RESOURCES 70800 {}
                VF_LOAD_RESOURCES 72001 {}
                """);
        var clock = new CommitClockEvidence.Bounds(true, "test", 3, 1, 1, 1, 0L, 0L);
        var window =
                QueuedIngressDiagnostics.resources(
                        List.of(log), 10000, 72000, clock, clock, new ObjectMapper());
        assertThat(window.throughRelativeMs()).isEqualTo(62_000);
        assertThat(window.opening().get("queued-hot-api.log")).hasSize(2);
        assertThat(window.samples().get("queued-hot-api.log"))
                .extracting(QueuedIngressDiagnostics.ResourceSample::relativeMs)
                .containsExactly(-2000L, 12000L, 16000L, 53000L, 60900L, 60800L);
        assertThat(window.coverage().get("queued-hot-api.log"))
                .isEqualTo(
                        new QueuedIngressDiagnostics.ResourceCoverage(
                                true, 6, -2000L, 60800L, 37000L, 4, 1));
    }

    @Test
    void openingGroupsKeepTraceErrors() {
        var a =
                new QueuedClaimLoadCheck.Sample(
                        null, 8, 100, 101, 133, 202, true, "OK", null, null, null, null, 1, 1, 3);
        var b =
                new QueuedClaimLoadCheck.Sample(
                        null, 9, 100, 101, 140, 202, true, "OK", null, null, null, null, 1, 2, 4);
        var log =
                List.of(
                        "VF_CLAIM_ROUTE 3 8 202 [102, 103]",
                        "VF_CLAIM_ROUTE 3 9 429 [105, 110, 111, 119, 120, 121, 129, 0, 0, 135]");
        var clock = new CommitClockEvidence.Bounds(true, "fixture", 3, 1, 1, 1, -5L, 7L);
        var report = QueuedIngressDiagnostics.report(log, 3, List.of(a, b), clock, 100);
        var first = (Map<?, ?>) ((Map<?, ?>) report.get("openingAcceptedBySecond")).get(0L);
        assertThat(first.get("schemaMismatch")).isEqualTo(1);
        assertThat(first.get("serverStatusVsClientOutcome")).isEqualTo(Map.of("429/OK", 1));
    }

    @Test
    void measuresQueueFullLookupAndBorrowWithoutCountingMissingOrReversedTimes() {
        var no =
                new QueuedClaimLoadCheck.Sample(
                        null, 8, 100, 101, 160, 429, false, "429", null, null, null, null, 1, 1, 3);
        var failed =
                new QueuedClaimLoadCheck.Sample(
                        null, 9, 100, 101, 160, 503, false, "503", null, null, null, null, 1, 2, 4);
        var log =
                List.of(
                        "VF_CLAIM_ROUTE 3 8 429 [102, 103, 104, 110, 111, 0, 0, 0, 0, 151, 112, 0, 115, 145, 116, 136]",
                        "VF_CLAIM_ROUTE 3 9 503 [102, 103, 104, 110, 111, 0, 0, 0, 0, 151, 112, 0, 115, 114, 116, 0]");
        var clock = new CommitClockEvidence.Bounds(true, "fixture", 3, 1, 1, 1, -5L, 7L);
        var report = QueuedIngressDiagnostics.report(log, 3, List.of(no, failed), clock, 100);
        var rejected = (Map<?, ?>) report.get("notAccepted");
        assertThat(rejected.get("matchedTraces")).isEqualTo(2);
        assertThat(rejected.get("negativeDurations")).isEqualTo(1);
        var stages = (Map<?, ?>) rejected.get("stageTimingsMs");
        assertThat(stages.get("queueFullLookup"))
                .isEqualTo(Map.of("count", 1, "p95Ms", 30L, "p99Ms", 30L));
        assertThat(stages.get("queueFullBorrow"))
                .isEqualTo(Map.of("count", 1, "p95Ms", 20L, "p99Ms", 20L));
    }

    @Test
    void preservesLegacyInboxTimingsAndSeparatesSuccessfulQueueFullReplays() {
        var ok =
                new QueuedClaimLoadCheck.Sample(
                        null, 8, 100, 101, 160, 202, true, "OK", null, null, null, null, 1, 1, 3);
        var replay =
                new QueuedClaimLoadCheck.Sample(
                        null, 9, 100, 101, 160, 202, true, "OK", null, null, null, null, 1, 2, 4);
        var log =
                List.of(
                        "VF_CLAIM_ROUTE 3 8 202 [102, 103, 104, 110, 111, 0, 0, 0, 0, 151, 112, 147]",
                        "VF_CLAIM_ROUTE 3 9 202 [102, 103, 104, 110, 111, 0, 0, 0, 0, 151, 112, 130, 113, 128, 114, 114]");
        var clock = new CommitClockEvidence.Bounds(true, "fixture", 3, 1, 1, 1, -5L, 7L);
        var report = QueuedIngressDiagnostics.report(log, 3, List.of(ok, replay), clock, 100);
        var accepted = (Map<?, ?>) report.get("accepted");
        assertThat(accepted.get("schemaMismatch")).isEqualTo(0);
        var stages = (Map<?, ?>) accepted.get("stageTimingsMs");
        assertThat(stages.get("durableInboxAdmission"))
                .isEqualTo(Map.of("count", 2, "p95Ms", 35L, "p99Ms", 35L));
        assertThat(stages.get("queueFullLookup"))
                .isEqualTo(Map.of("count", 1, "p95Ms", 15L, "p99Ms", 15L));
        assertThat(stages.get("queueFullBorrow"))
                .isEqualTo(Map.of("count", 1, "p95Ms", 0L, "p99Ms", 0L));
        var receipts = (Map<?, ?>) report.get("receiptTimings");
        assertThat(receipts.get("complete")).isEqualTo(false);
        assertThat(((ReceiptDiagnostics.Summary) receipts.get("all")).stages()).isEmpty();
    }

    @Test
    void separatesInterruptedResponsesFromCompletedReceiptsAndChecksTheFinalLedger() {
        var timeout = sample(8, 100, 101, 160, 500, false);
        var cut =
                new QueuedClaimLoadCheck.Sample(
                        null,
                        9,
                        100,
                        102,
                        166,
                        0,
                        false,
                        "IOException/INCOMPLETE_RESPONSE",
                        null,
                        null,
                        null,
                        null,
                        1,
                        1,
                        3);
        var lost = sample(10, 100, 102, 167, 202, false);
        var log =
                List.of(
                        "VF_RECEIPT_FAILURE SESSION_BEFORE_FLUSH "
                                + SQL_ROUTE.replace("8 202", "8 500"),
                        "VF_RECEIPT_FAILURE WRITE " + SQL_ROUTE.replace("3 8", "3 9"),
                        RECEIPT + SQL_ROUTE.replace("3 8", "3 10"));
        var clock = new CommitClockEvidence.Bounds(true, "fixture", 3, 1, 1, 1, -5L, 7L);
        var owned =
                new QueuedClaimLoadCheck.Decision(
                        9,
                        "claim",
                        null,
                        "order",
                        "voucher",
                        1,
                        2,
                        true,
                        "store",
                        3,
                        "private-code");
        var report =
                QueuedIngressDiagnostics.report(
                        log, 3, List.of(timeout, cut, lost), clock, 100, Map.of(9L, owned));
        assertThat(report.get("receiptExceptions"))
                .isEqualTo(
                        List.of(
                                Map.of(
                                        "count",
                                        1,
                                        "outcome",
                                        new QueuedIngressDiagnostics.ReceiptException(
                                                "SESSION_BEFORE_FLUSH",
                                                500,
                                                "HTTP_500",
                                                "NO_DECISION")),
                                Map.of(
                                        "count",
                                        1,
                                        "outcome",
                                        new QueuedIngressDiagnostics.ReceiptException(
                                                "WRITE",
                                                202,
                                                "IOException/INCOMPLETE_RESPONSE",
                                                "OWNED_VOUCHER")),
                                Map.of(
                                        "count",
                                        1,
                                        "outcome",
                                        new QueuedIngressDiagnostics.ReceiptException(
                                                "UNOBSERVED", 202, "INVALID_202", "NO_DECISION"))));
        var receipts = (Map<?, ?>) report.get("receiptTimings");
        assertThat(((ReceiptDiagnostics.Summary) receipts.get("all")).samples()).isZero();
    }

    @Test
    void groupsReceiptsByPlannedTimeAndReusesTheSlowestClientRequests() {
        var first = sample(8, 100, 101, 160, 202, true);
        var delayed = sample(9, 10_099, 10_120, 10_500, 202, true);
        var later = sample(10, 10_100, 10_110, 10_200, 202, true);
        var log =
                List.of(
                        "log prefix " + RECEIPT + SQL_ROUTE,
                        "VF_RECEIPT_NS 0 0 0 2000000 0 0 0 0 0 2000000 2 0 0 "
                                + SQL_ROUTE.replace("3 8 202", "3 9 202"),
                        "VF_RECEIPT_NS 0 0 0 0 0 0 0 3000000 0 3000000 1 2 1 "
                                + SQL_ROUTE.replace("3 8 202", "3 10 202"));
        var report = receiptReport(log, List.of(first, delayed, later));
        var receipts = (Map<?, ?>) report.get("receiptTimings");
        assertThat(receipts.get("complete")).isEqualTo(true);
        var all = (ReceiptDiagnostics.Summary) receipts.get("all");
        assertThat(all.samples()).isEqualTo(3);
        assertThat(all.stages()).hasSize(10);
        assertThat(all.stages().get("total"))
                .isEqualTo(new InboxBatchDiagnostics.Timings(3, 2.0, 3.0, 3.0));
        assertThat(all.stages().get("sessionAfterFlush").p95Ms()).isEqualTo(0.000009);
        assertThat(all.longestStage())
                .isEqualTo(Map.of("write", 1, "sessionBeforeFlush", 1, "sessionAfterFlush", 1));
        assertThat(all.writeCalls()).isEqualTo(4);
        assertThat(all.flushCalls()).isEqualTo(3);
        assertThat(all.sessionSaves()).isEqualTo(3);
        assertThat(all.requestsWithSessionSave()).isEqualTo(2);
        assertThat(all.sessionOperations().samples()).isZero();
        assertThat(((ReceiptDiagnostics.Summary) receipts.get("opening")).samples()).isEqualTo(2);
        assertThat(((ReceiptDiagnostics.Summary) receipts.get("later")).longestStage())
                .isEqualTo(Map.of("sessionBeforeFlush", 1));
        assertThat(((ReceiptDiagnostics.Summary) receipts.get("slowest")).longestStage())
                .isEqualTo(Map.of("write", 1));
    }

    @Test
    void groupsSessionFailuresAndUntracedClientErrorsByActualSendSecond() {
        var log =
                List.of(
                        "probe VF_SESSION_REDIS ISOLATED",
                        "VF_SESSION_FAILURE SESSION_BEFORE_FLUSH HASH_WRITE TIMEOUT 2000000 3100000 "
                                + "VF_SESSION_FAILURE SESSION_AFTER_FLUSH UNKNOWN CONNECTION 0 1000000 "
                                + "VF_RECEIPT_FAILURE SESSION_BEFORE_FLUSH "
                                + SQL_ROUTE.replace("8 202", "8 500"),
                        "VF_SESSION_NS "
                                + BEFORE
                                + AFTER
                                + RECEIPT
                                + SQL_ROUTE.replace("3 8", "3 9"));
        var report =
                receiptReport(
                        log,
                        List.of(
                                sample(8, 100, 1100, 1150, 500, false),
                                sample(9, 100, 1101, 1175, 202, true),
                                untraced(10, 403, "403_FORBIDDEN"),
                                untraced(11, 403, "403_CSRF_INVALID"),
                                untraced(12, 503, "503_RATE_LIMIT_UNAVAILABLE"),
                                untraced(13, 503, "503_SYSTEM_BUSY")));
        assertThat(report.get("sessionRedisConnection")).isEqualTo("ISOLATED");
        var stats = (SessionOpeningDiagnostics.Report) report.get("sessionDiagnostics");
        assertThat(stats.missingFailureDetails()).isZero();
        var before = stats.failedSaves().get("SESSION_BEFORE_FLUSH/HASH_WRITE/TIMEOUT");
        assertThat(before.operation().p95Ms()).isEqualTo(2.0);
        assertThat(before.save().p95Ms()).isEqualTo(3.1);
        assertThat(
                        stats.failedSaves()
                                .get("SESSION_AFTER_FLUSH/UNKNOWN/CONNECTION")
                                .operation()
                                .samples())
                .isZero();
        assertThat(stats.bySendSecond().get(0L).sent()).isZero();
        var bucket = stats.bySendSecond().get(1L);
        assertThat(bucket.sent()).isEqualTo(6);
        assertThat(bucket.forbidden()).isOne();
        assertThat(bucket.csrfInvalid()).isOne();
        assertThat(bucket.rateLimitUnavailable()).isOne();
        assertThat(bucket.failedSaves()).hasSize(2);
        assertThat(bucket.successfulBeforeFlush().samples()).isOne();
        assertThat(bucket.successfulAfterFlush().samples()).isOne();
    }

    private static QueuedClaimLoadCheck.Sample untraced(long user, int status, String code) {
        return new QueuedClaimLoadCheck.Sample(
                null, user, 100, 1100, 1200, status, false, code, null, null, null, null, 1, 1, 3);
    }

    @Test
    void rejectsInvalidFailureDetailsAndConflictingConnectionMarkers() {
        for (var detail :
                List.of(
                        "",
                        "HASH_WRITE TIMEOUT 3 2",
                        "UNKNOWN OTHER 4 5",
                        "EXISTS DATA_ACCESS 1 9223372036854775808",
                        "private-value OTHER 1 2")) {
            var report =
                    receiptReport(
                            List.of(
                                    "VF_SESSION_REDIS SHARED",
                                    "VF_SESSION_REDIS ISOLATED",
                                    "VF_SESSION_FAILURE SESSION_AFTER_FLUSH "
                                            + detail
                                            + " VF_RECEIPT_FAILURE SESSION_AFTER_FLUSH "
                                            + SQL_ROUTE),
                            List.of(sample(8, 100, 101, 160, 0, false)));
            var stats = (SessionOpeningDiagnostics.Report) report.get("sessionDiagnostics");
            assertThat(stats.failedSaves()).isEmpty();
            assertThat(stats.missingFailureDetails()).isOne();
            assertThat(report.get("sessionRedisConnection")).isEqualTo("CONFLICT");
        }
    }

    @Test
    void separatesSessionCommandsByFlushAndCountsTimeOncePerRequestWithinTheSameCohorts() {
        var opening = sample(8, 100, 101, 160, 202, true);
        var later = sample(9, 10_100, 10_110, 10_400, 202, true);
        var log =
                List.of(
                        "log prefix VF_SESSION_NS " + BEFORE + AFTER + RECEIPT + SQL_ROUTE,
                        "VF_SESSION_NS 2 1 0 0 0 5 2 0 0 0 2 "
                                + EMPTY
                                + "VF_RECEIPT_NS 1 2 3 4 5 6 7 8 0 36 1 1 2 "
                                + SQL_ROUTE.replace("3 8 202", "3 9 202"));
        var receipts =
                (Map<?, ?>) receiptReport(log, List.of(opening, later)).get("receiptTimings");
        var operations = ((ReceiptDiagnostics.Summary) receipts.get("all")).sessionOperations();
        assertThat(operations.samples()).isEqualTo(2);
        var before = operations.beforeFlush();
        assertThat(before.saves()).isEqualTo(3);
        assertThat(before.calls())
                .isEqualTo(
                        Map.of(
                                "acquire",
                                5L,
                                "exists",
                                1L,
                                "hashWrite",
                                1L,
                                "expire",
                                1L,
                                "script",
                                2L));
        assertThat(before.stages().get("acquire").samples()).isEqualTo(2);
        assertThat(before.stages().get("script"))
                .isEqualTo(new InboxBatchDiagnostics.Timings(1, 0.000005, 0.000005, 0.000005));
        assertThat(before.stages().get("other"))
                .isEqualTo(new InboxBatchDiagnostics.Timings(2, 0.000001, 0.000002, 0.000002));
        assertThat(before.longestStage()).isEqualTo(Map.of("hashWrite", 1, "script", 1));
        var after = operations.afterFlush();
        assertThat(after.saves()).isOne();
        assertThat(after.longestStage()).isEqualTo(Map.of("exists", 1));
        assertThat(after.stages().get("script"))
                .isEqualTo(new InboxBatchDiagnostics.Timings(0, null, null, null));
        assertThat(after.stages().get("other").samples()).isOne();
        var early = ((ReceiptDiagnostics.Summary) receipts.get("opening")).sessionOperations();
        var late = ((ReceiptDiagnostics.Summary) receipts.get("later")).sessionOperations();
        assertThat(early.samples()).isOne();
        assertThat(early.beforeFlush().calls().get("script")).isZero();
        assertThat(late.samples()).isOne();
        assertThat(late.beforeFlush().calls().get("script")).isEqualTo(2L);
        assertThat(late.afterFlush().longestStage()).isEmpty();
        assertThat(((ReceiptDiagnostics.Summary) receipts.get("slowest")).sessionOperations())
                .isEqualTo(late);
    }

    @Test
    void ignoresInvalidSessionOperationsWithoutLosingTheParentReceipt() {
        var ok = sample(8, 100, 101, 160, 202, true);
        for (String fields :
                List.of(
                        BEFORE,
                        BEFORE + AFTER + "0 ",
                        BEFORE + "-1 " + AFTER.substring(2),
                        EMPTY + "2 " + AFTER.substring(2),
                        "2 " + BEFORE.substring(2) + AFTER,
                        BEFORE + "1 1 9 0 0 0 1 1 0 0 0 ",
                        "1 1 2 3 1 0 3 1 0 1 0 " + AFTER,
                        "1 9223372036854775808 " + BEFORE.substring(4) + AFTER,
                        "1 1 2 3 1 0 2147483648 1 1 1 0 " + AFTER)) {
            var log = List.of("VF_SESSION_NS " + fields + RECEIPT + SQL_ROUTE);
            var receipts = (Map<?, ?>) receiptReport(log, List.of(ok)).get("receiptTimings");
            var all = (ReceiptDiagnostics.Summary) receipts.get("all");
            assertThat(receipts.get("complete")).isEqualTo(true);
            assertThat(all.sessionSaves()).isEqualTo(2);
            assertThat(all.sessionOperations().samples()).as(fields).isZero();
            assertThat(all.sessionOperations().beforeFlush().saves()).isZero();
        }
    }

    @Test
    void missingOrInvalidReceiptPrefixesPreserveRouteDataWithoutInventingDurations() {
        var ok = sample(8, 100, 101, 160, 202, true);
        for (String prefix :
                List.of(
                        "",
                        RECEIPT + "extra ",
                        RECEIPT.replace("8 9", "9"),
                        RECEIPT.replace("45", "46"),
                        RECEIPT.replace(" 1 2 3", " -1 2 3"),
                        RECEIPT.replace("45 1", "45 0"),
                        RECEIPT.replace("45 1", "45 2147483648"),
                        "VF_RECEIPT_NS 9223372036854775807 9223372036854775807 3 0 0 0 0 0 0 1 1 0 0 ")) {
            var report = receiptReport(List.of(prefix + SQL_ROUTE), List.of(ok));
            assertThat(((Map<?, ?>) report.get("accepted")).get("matchedTraces")).isEqualTo(1);
            var receipts = (Map<?, ?>) report.get("receiptTimings");
            assertThat(receipts.get("complete")).as(prefix).isEqualTo(false);
            assertThat(((ReceiptDiagnostics.Summary) receipts.get("all")).samples())
                    .as(prefix)
                    .isZero();
        }
    }

    @Test
    void onlyCountsMatchedSql202ReceiptsOnceAndMarksDuplicateOrMissingTracesIncomplete() {
        var ok = sample(8, 100, 101, 160, 202, true);
        var rejected = sample(9, 100, 101, 170, 429, false);
        var invalid = sample(10, 100, 101, 180, 202, false);
        var log =
                List.of(
                        RECEIPT + SQL_ROUTE.replace("3 8 202", "4 8 202"),
                        RECEIPT + SQL_ROUTE.replace("3 8 202", "3 9 429"),
                        RECEIPT + SQL_ROUTE.replace("3 8 202", "3 10 202"),
                        RECEIPT + SQL_ROUTE,
                        RECEIPT + SQL_ROUTE);
        var report = receiptReport(log, List.of(ok, rejected, invalid));
        assertThat(report.get("duplicateTraces")).isEqualTo(1);
        var receipts = (Map<?, ?>) report.get("receiptTimings");
        assertThat(((ReceiptDiagnostics.Summary) receipts.get("all")).samples()).isEqualTo(1);
        assertThat(receipts.get("complete")).isEqualTo(false);

        for (String route :
                List.of(
                        SQL_ROUTE.replace("202", "429"),
                        SQL_ROUTE.replace("112, 130", "112, 0"),
                        SQL_ROUTE.replace("3 8 202", "3 7 202"),
                        "VF_CLAIM_ROUTE 3 8 202 [102, 103]")) {
            var missing =
                    (Map<?, ?>)
                            receiptReport(List.of(RECEIPT + route), List.of(ok))
                                    .get("receiptTimings");
            assertThat(((ReceiptDiagnostics.Summary) missing.get("all")).samples()).isZero();
            assertThat(missing.get("complete")).isEqualTo(false);
        }
        var mismatch = sample(8, 100, 101, 160, 200, true);
        var mismatched =
                (Map<?, ?>)
                        receiptReport(List.of(RECEIPT + SQL_ROUTE), List.of(mismatch))
                                .get("receiptTimings");
        assertThat(((ReceiptDiagnostics.Summary) mismatched.get("all")).samples()).isZero();
    }

    @Test
    void pairsOnlyExactCommitAndClaimAndKeepsMissingCallbacksOutOfDurations() {
        var clients =
                List.of(
                        sample(8, 100, 101, 133, 202, true),
                        sample(9, 100, 101, 150, 500, false),
                        sample(10, 100, 101, 141, 202, true),
                        sample(11, 100, 101, 141, 202, true));
        var timeline = new InboxReceiptTimeline(3, clients, 100);
        var attempt =
                new InboxWriterDiagnostics.Attempt(
                        102,
                        2L,
                        "w",
                        1L,
                        1,
                        "ok",
                        3,
                        5L,
                        0L,
                        10L,
                        25L,
                        null,
                        new InboxBatchDiagnostics.Stage(10, 20),
                        null);
        var claims =
                clients.subList(0, 3).stream()
                        .map(
                                r ->
                                        com.example.voucherflow.queue.ClaimCommand.idFor(
                                                        3, r.user())
                                                .toString())
                        .toList();
        timeline.batch(5, attempt, claims);
        timeline.route(
                "VF_SIGNAL_NS 32 33 33 VF_INBOX_HTTP 0 0 30 31 32 33 34 35 36 0 37 38 VF_CLAIM_ROUTE 3 8 202 [1]");
        timeline.route("VF_INBOX_HTTP 0 0 30 31 32 33 34 0 40 1 0 0 VF_CLAIM_ROUTE 3 9 500 [1]");
        timeline.route("VF_INBOX_HTTP 1 2 29 31 32 0 0 0 0 0 36 37 VF_CLAIM_ROUTE 3 10 202 [1]");
        timeline.route("VF_INBOX_HTTP 1 2 30 31 32 0 0 0 0 0 36 37 VF_CLAIM_ROUTE 3 11 202 [1]");
        var report = timeline.report();
        assertThat(report.unmatchedCommits()).isEqualTo(2);
        assertThat(report.acceptedUnpaired()).isEqualTo(2);
        var mixed = report.affectedBatches().getFirst();
        assertThat(mixed.attemptIndex()).isEqualTo(5);
        assertThat(mixed.acknowledged().stages())
                .containsKeys("commitToFlushed", "dispatchToCallback");
        assertThat(report.openingWriters().get("w").stages().get("signalLog").samples()).isOne();
        assertThat(report.opening().stages().get("resumeToController").samples()).isOne();
        assertThat(report.steady().requests()).isZero();
        assertThat(mixed.missing().stages()).doesNotContainKey("signalLog");
        assertThat(mixed.missing().hashTimeouts()).isOne();
        assertThat(mixed.missing().stages())
                .containsKey("hash")
                .doesNotContainKeys("dispatchToCallback", "flush");
        timeline.batch(6, attempt, claims);
        assertThat(timeline.report().pairedBatches()).isZero();
    }

    private static QueuedClaimLoadCheck.Sample sample(
            long user, long planned, long started, long responded, int status, boolean valid) {
        return new QueuedClaimLoadCheck.Sample(
                null,
                user,
                planned,
                started,
                responded,
                status,
                valid,
                Integer.toString(status),
                null,
                null,
                null,
                null,
                1,
                1,
                3);
    }

    private static Map<String, Object> receiptReport(
            List<String> log, List<QueuedClaimLoadCheck.Sample> samples) {
        var clock = new CommitClockEvidence.Bounds(true, "fixture", 3, 1, 1, 1, -5L, 7L);
        return QueuedIngressDiagnostics.report(log, 3, samples, clock, 100);
    }

    @Test
    void joinsTracesByCampaignAndUserAndSkipsStagesThatWereNeverReached() {
        var ok =
                new QueuedClaimLoadCheck.Sample(
                        null, 8, 100, 101, 133, 202, true, "202_OK", null, null, null, null, 1, 1,
                        3);
        var no =
                new QueuedClaimLoadCheck.Sample(
                        null, 9, 100, 101, 140, 429, false, "429", null, null, null, null, 1, 2, 4);
        var log =
                List.of(
                        "VF_CLAIM_ROUTE 3 8 202 [102, 103, 104, 110, 111, 112, 117, 123, 127, 131]",
                        "VF_CLAIM_ROUTE 4 8 202 [102, 103, 104, 110, 111, 112, 117, 123, 127, 131]",
                        "VF_CLAIM_ROUTE 3 9 429 [105, 110, 111, 119, 120, 121, 129, 0, 0, 135]");
        var clock = new CommitClockEvidence.Bounds(true, "fixture", 3, 1, 1, 1, -5L, 7L);
        var report = QueuedIngressDiagnostics.report(log, 3, List.of(ok, no), clock, 100);
        var accepted = (Map<?, ?>) report.get("accepted");
        var rejected = (Map<?, ?>) report.get("notAccepted");
        assertThat(accepted.get("matchedTraces")).isEqualTo(1);
        assertThat(((Map<?, ?>) report.get("openingAcceptedBySecond")).get(0L)).isEqualTo(accepted);
        assertThat(rejected.get("matchedTraces")).isEqualTo(1);
        assertThat(((Map<?, ?>) accepted.get("stageTimingsMs")).get("brokerAck"))
                .isEqualTo(Map.of("count", 1, "p95Ms", 6L, "p99Ms", 6L));
        var stages = (Map<?, ?>) accepted.get("stageTimingsMs");
        assertThat(stages.get("clientSendToServletFilterUpperBound"))
                .isEqualTo(Map.of("count", 1, "p95Ms", 9L, "p99Ms", 9L));
        assertThat(stages.get("servletCompletionToClientReceiptUpperBound"))
                .isEqualTo(Map.of("count", 1, "p95Ms", 7L, "p99Ms", 7L));
        assertThat(((Map<?, ?>) report.get("slowestFivePercentAccepted")).get("matchedTraces"))
                .isEqualTo(1);
        var rejectedStages = (Map<?, ?>) rejected.get("stageTimingsMs");
        assertThat(rejectedStages.get("reserve"))
                .isEqualTo(Map.of("count", 1, "p95Ms", 8L, "p99Ms", 8L));
        assertThat(rejectedStages.get("brokerAck")).isNull();
        assertThat(report.get("duplicateTraces")).isEqualTo(0);
    }
}
