package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.QueuedClaimLoadCheck.Account;
import com.example.voucherflow.QueuedClaimLoadCheck.ClientClock;
import com.example.voucherflow.QueuedClaimLoadCheck.Decision;
import com.example.voucherflow.QueuedClaimLoadCheck.Event;
import com.example.voucherflow.QueuedClaimLoadCheck.InboxReceiptRecovery;
import com.example.voucherflow.QueuedClaimLoadCheck.Response;
import com.example.voucherflow.QueuedClaimLoadCheck.Sample;
import com.example.voucherflow.queue.ClaimCommand;
import java.net.http.HttpTimeoutException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

class InboxReceiptRecoveryTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Instant EXPIRY = Instant.parse("2026-12-31T16:00:00.123Z");
    private static final ClientClock CLOCK = new ClientClock(0, 0);

    @Test
    void onlyReadsMissingReceiptsWithAnOwnedVoucherAndKeepsTheFirstAttemptUnchanged()
            throws Exception {
        var missing = sample(2, false, 1);
        var samples =
                List.of(
                        sample(1, true, 1),
                        missing,
                        sample(3, false, 0),
                        sample(4, false, 1),
                        sample(5, false, 1),
                        sample(6, false, 1));
        var decisions =
                Map.of(
                        1L,
                        decision(1),
                        2L,
                        decision(2),
                        3L,
                        decision(3),
                        5L,
                        new Decision(
                                5, "claim", "OUT_OF_STOCK", null, null, 0, 0, false, null, 0, null),
                        6L,
                        new Decision(6, "claim", null, "11", "12", 0, 0, false, "13", 0, null));
        var users = accounts(6);
        var report =
                InboxReceiptRecovery.inspect(
                        24,
                        samples,
                        decisions,
                        users,
                        CLOCK,
                        (owner, path) -> {
                            assertThat(owner).isSameAs(users.get(1));
                            assertThat(path)
                                    .isEqualTo("/api/me/claims/by-campaign/24?includeVoucher=true");
                            return fulfilled(owner.id(), "test-code");
                        });
        assertThat(report).isEqualTo(new InboxReceiptRecovery(1, 1, 1, 0, Map.of()));
        assertThat(missing.valid()).isFalse();
        assertThat(missing.claimId()).isNull();
        assertThat(JSON.writeValueAsString(report))
                .doesNotContain("test-code", "cookie", decision(2).claimId());
    }

    @Test
    void separatesRequestFailuresAndMismatchedDecisionsOrDetailsWithoutLoggingSecrets()
            throws Exception {
        var samples = IntStream.rangeClosed(1, 5).mapToObj(i -> sample(i, false, 1)).toList();
        var report =
                InboxReceiptRecovery.inspect(
                        24,
                        samples,
                        decisions(samples),
                        accounts(5),
                        CLOCK,
                        (owner, path) ->
                                switch ((int) owner.id()) {
                                    case 1 -> new Response(401, JSON.createObjectNode(), 1, 2);
                                    case 2 -> throw new HttpTimeoutException("private-cookie");
                                    case 3 -> fulfilled(4, "test-code");
                                    case 4 -> fulfilled(4, "other-code");
                                    default ->
                                            new Response(
                                                    200,
                                                    JSON.readTree(
                                                            """
                            {"code":"OK","data":{"claimId":"%s","status":"QUEUED"}}
                            """
                                                                    .formatted(
                                                                            decision(5).claimId())),
                                                    1,
                                                    2);
                                });
        assertThat(report)
                .isEqualTo(
                        new InboxReceiptRecovery(
                                5,
                                5,
                                0,
                                0,
                                Map.of(
                                        "HTTP_401",
                                        1,
                                        "ERROR_HttpTimeoutException/TIMEOUT",
                                        1,
                                        "CLAIM_MISMATCH",
                                        1,
                                        "DETAIL_MISMATCH",
                                        1,
                                        "PENDING",
                                        1)));
        assertThat(JSON.writeValueAsString(report)).doesNotContain("private-cookie", "other-code");
    }

    @Test
    void boundsLookupsAndShowsAllUntestedUsers() throws Exception {
        var samples = IntStream.rangeClosed(1, 260).mapToObj(i -> sample(i, false, 1)).toList();
        var report =
                InboxReceiptRecovery.inspect(
                        24,
                        samples,
                        decisions(samples),
                        accounts(260),
                        CLOCK,
                        (owner, path) -> new Response(404, JSON.createObjectNode(), 1, 2));
        assertThat(report)
                .isEqualTo(new InboxReceiptRecovery(260, 256, 0, 4, Map.of("HTTP_404", 256)));
    }

    private static List<Account> accounts(int size) {
        return IntStream.rangeClosed(1, size)
                .mapToObj(i -> new Account(i, "cookie-" + i, "csrf"))
                .toList();
    }

    private static Sample sample(int user, boolean valid, long sentNanos) {
        return new Sample(
                new Event("queued", user - 1, 0),
                user,
                0,
                0,
                0,
                valid ? 202 : 500,
                valid,
                valid ? "202_OK" : "500_ERROR",
                null,
                null,
                null,
                null,
                1,
                sentNanos,
                2);
    }

    private static Map<Long, Decision> decisions(List<Sample> samples) {
        return samples.stream().collect(Collectors.toMap(Sample::user, s -> decision(s.user())));
    }

    private static Decision decision(long user) {
        return new Decision(
                user,
                ClaimCommand.idFor(24, user).toString(),
                null,
                "21",
                "22",
                0,
                0,
                true,
                "23",
                EXPIRY.toEpochMilli(),
                "test-code");
    }

    private static Response fulfilled(long user, String code) {
        return new Response(
                200,
                JSON.readTree(
                        """
                {"code":"OK","data":{"claimId":"%s","status":"FULFILLED","orderId":"21","voucherId":"22",
                "voucher":{"orderId":"21","id":"22","campaignId":"24","storeId":"23","status":"UNUSED",
                "expiresAt":"%s","redemptionCode":"%s"}}}
                """
                                .formatted(decision(user).claimId(), EXPIRY, code)),
                1,
                2);
    }
}
