package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper.Existing;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper.Owner;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper.ReceiptRow;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class InboxReceiptLookupTest {
    private final ClaimInboxAdmissionMapper inbox = mock();
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final CountDownLatch started = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);

    private void blockFirstQuery() {
        when(inbox.existing(anyLong(), anyList()))
                .thenAnswer(
                        call -> {
                            long campaign = call.getArgument(0);
                            List<Long> users = call.getArgument(1);
                            if (users.contains(0L)) {
                                started.countDown();
                                if (!release.await(5, TimeUnit.SECONDS))
                                    throw new IllegalStateException("lookup blocked");
                            }
                            return users.stream()
                                    .map(
                                            user ->
                                                    new Existing(
                                                            user,
                                                            ClaimCommand.idFor(campaign, user)
                                                                    .toString()))
                                    .toList();
                        });
    }

    private void waitForDepth(int size) {
        var depth = metrics.get("vf.claim.inbox.admission.lookup.depth").gauge();
        await().atMost(Duration.ofSeconds(2)).until(() -> depth.value() == size);
    }

    private static boolean check(InboxReceiptLookup lookup, long campaign, long user) {
        return lookup.check(campaign, user, ClaimCommand.idFor(campaign, user));
    }

    @Test
    void brokerRetryAfterConfirmationDoesNotJoinAnOlderNegativeRead() throws Exception {
        var broker = mock(BrokerClaimAdmissions.class);
        when(broker.confirmedForCampaign(1, List.of(1L)))
                .thenAnswer(
                        call -> {
                            started.countDown();
                            if (!release.await(5, TimeUnit.SECONDS))
                                throw new IllegalStateException("lookup blocked");
                            return List.of();
                        })
                .thenReturn(List.of(new Existing(1, ClaimCommand.idFor(1, 1).toString())));
        try (var clients = Executors.newVirtualThreadPerTaskExecutor();
                var lookup = new InboxReceiptLookup(broker, metrics, 5_000)) {
            var old = clients.submit(() -> check(lookup, 1, 1));
            assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();
            // 第一条 SELECT 已取到空快照，之后主库确认提交，第二个调用必须读到新结果。
            var fresh = clients.submit(() -> check(lookup, 1, 1));
            await().atMost(Duration.ofSeconds(2))
                    .until(
                            () ->
                                    metrics.get("vf.claim.broker.lookup.depth").gauge().value()
                                                    + metrics.get("vf.claim.broker.lookup.joined")
                                                            .counter()
                                                            .count()
                                            == 1);
            release.countDown();
            assertThat(old.get()).isFalse();
            assertThat(fresh.get()).isTrue();
        }
    }

    @Test
    void brokerFallbackBatchesByCampaignAndNeverTurnsUncertaintyIntoARejection() throws Exception {
        var broker = mock(BrokerClaimAdmissions.class);
        when(broker.confirmedForCampaign(anyLong(), anyList()))
                .thenAnswer(
                        call -> {
                            long campaign = call.getArgument(0);
                            List<Long> users = call.getArgument(1);
                            if (campaign == 2) throw new IllegalStateException("unavailable");
                            if (users.contains(0L)) {
                                started.countDown();
                                if (!release.await(5, TimeUnit.SECONDS))
                                    throw new IllegalStateException("lookup blocked");
                                return List.of();
                            }
                            return List.of(
                                    new Existing(1, ClaimCommand.idFor(campaign, 1).toString()));
                        });
        try (var clients = Executors.newVirtualThreadPerTaskExecutor();
                var lookup = new InboxReceiptLookup(broker, metrics, 5_000)) {
            var first = clients.submit(() -> check(lookup, 1, 0));
            assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();
            var accepted = clients.submit(() -> check(lookup, 1, 1));
            var missing = clients.submit(() -> check(lookup, 1, 2));
            var retry = clients.submit(() -> check(lookup, 1, 1));
            await().atMost(Duration.ofSeconds(2))
                    .until(
                            () ->
                                    metrics.get("vf.claim.broker.lookup.depth").gauge().value() == 2
                                            && metrics.get("vf.claim.broker.lookup.joined")
                                                            .counter()
                                                            .count()
                                                    == 1);
            release.countDown();
            assertThat(first.get()).isFalse();
            assertThat(accepted.get()).isTrue();
            assertThat(retry.get()).isTrue();
            assertThat(missing.get()).isFalse();
            verify(broker, times(2)).confirmedForCampaign(anyLong(), anyList());
            assertThatThrownBy(() -> lookup.check(1, 1, ClaimCommand.idFor(1, 2)))
                    .isInstanceOfSatisfying(
                            BusinessException.class,
                            e -> assertThat(e.code()).isEqualTo(ErrorCode.RESULT_UNKNOWN));
            assertThatThrownBy(() -> check(lookup, 2, 1))
                    .isInstanceOfSatisfying(
                            BusinessException.class,
                            e -> assertThat(e.code()).isEqualTo(ErrorCode.RESULT_UNKNOWN));
        }
    }

    @Test
    void simultaneousRetriesShareOnePrimaryReadEvenAfterTheBatchHasStarted() throws Exception {
        blockFirstQuery();
        try (var clients = Executors.newVirtualThreadPerTaskExecutor();
                var lookup = new InboxReceiptLookup(inbox, metrics, 5_000, true)) {
            var first = clients.submit(() -> check(lookup, 1, 0));
            assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();
            var second = clients.submit(() -> check(lookup, 1, 0));
            await().atMost(Duration.ofSeconds(2))
                    .until(
                            () ->
                                    metrics.get("vf.claim.inbox.admission.lookup.joined")
                                                    .counter()
                                                    .count()
                                            == 1);
            first.cancel(true);
            release.countDown();
            assertThat(second.get(2, TimeUnit.SECONDS)).isTrue();
            verify(inbox).existing(1, List.of(0L));
        }
    }

    @Test
    void activeCampaignsShareOneStatementAndNeverLoadSelloutSnapshots() throws Exception {
        when(inbox.receiptsAndSellouts(anyList(), anyList()))
                .thenAnswer(
                        call -> {
                            List<Owner> owners = call.getArgument(0);
                            List<Long> campaigns = call.getArgument(1);
                            if (campaigns.contains(99L)) {
                                started.countDown();
                                if (!release.await(5, TimeUnit.SECONDS))
                                    throw new IllegalStateException("lookup blocked");
                                return List.of();
                            }
                            assertThat(owners)
                                    .containsExactlyInAnyOrder(
                                            new Owner(1, 7), new Owner(2, 7), new Owner(1, 8));
                            assertThat(campaigns).containsExactlyInAnyOrder(1L, 2L);
                            return List.of(
                                    new ReceiptRow(1, 7L, ClaimCommand.idFor(1, 7).toString()),
                                    new ReceiptRow(1, 8L, ClaimCommand.idFor(2, 8).toString()));
                        });
        try (var clients = Executors.newVirtualThreadPerTaskExecutor();
                var lookup =
                        new InboxReceiptLookup(
                                inbox, metrics, 5_000, true, new InboxSellouts(inbox, metrics))) {
            var blocker = clients.submit(() -> check(lookup, 99, 1));
            assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();
            var owner = clients.submit(() -> check(lookup, 1, 7));
            var missing = clients.submit(() -> lookup.receipt(2, 7, ClaimCommand.idFor(2, 7)));
            var mismatch = clients.submit(() -> check(lookup, 1, 8));
            waitForDepth(3);
            release.countDown();
            assertThat(blocker.get(2, TimeUnit.SECONDS)).isFalse();
            assertThat(owner.get(2, TimeUnit.SECONDS)).isTrue();
            assertThat(missing.get(2, TimeUnit.SECONDS))
                    .isEqualTo(InboxReceiptLookup.Receipt.MISSING);
            assertThatThrownBy(() -> mismatch.get(2, TimeUnit.SECONDS))
                    .cause()
                    .isInstanceOfSatisfying(
                            BusinessException.class,
                            error -> assertThat(error.code()).isEqualTo(ErrorCode.RESULT_UNKNOWN));
            verify(inbox, times(2)).receiptsAndSellouts(anyList(), anyList());
            verify(inbox, times(0)).sealedReceipts(anyLong(), anyInt());
            verify(inbox, times(0)).existing(anyLong(), anyList());
        }
    }

    @Test
    void oneSealedSnapshotAnswersKnownAndUnknownOwnersWithoutRepeatedPrimaryQueries() {
        var claim = ClaimCommand.idFor(8, 1);
        when(inbox.receiptsAndSellouts(List.of(new Owner(8, 1)), List.of(8L)))
                .thenReturn(
                        List.of(
                                new ReceiptRow(8, 1L, claim.toString()),
                                new ReceiptRow(8, null, null)));
        when(inbox.sealedReceipts(8, InboxSellouts.MAX_RECEIPTS + 1))
                .thenReturn(List.of(new Existing(1, claim.toString())));
        try (var lookup =
                new InboxReceiptLookup(
                        inbox, metrics, 5_000, true, new InboxSellouts(inbox, metrics))) {
            assertThat(lookup.receipt(8, 1, claim)).isEqualTo(InboxReceiptLookup.Receipt.ACCEPTED);
            for (int user = 2; user <= 1_000; user++) {
                assertThat(lookup.receipt(8, user, ClaimCommand.idFor(8, user)))
                        .isEqualTo(InboxReceiptLookup.Receipt.SOLD_OUT);
            }
            assertThatThrownBy(() -> lookup.receipt(8, 1, UUID.randomUUID()))
                    .isInstanceOfSatisfying(
                            BusinessException.class,
                            e -> assertThat(e.code()).isEqualTo(ErrorCode.RESULT_UNKNOWN));
            verify(inbox).sealedReceipts(8, InboxSellouts.MAX_RECEIPTS + 1);
            verify(inbox).receiptsAndSellouts(anyList(), anyList());
            verify(inbox, times(0)).existing(anyLong(), anyList());
        }
    }

    @Test
    void aTruncatedSnapshotUsesOwnerQueriesAndAMalformedReceiptNeverReturnsSoldOut() {
        var first = new Existing(1, ClaimCommand.idFor(8, 1).toString());
        var last = new Existing(11_000, ClaimCommand.idFor(8, 11_000).toString());
        when(inbox.sealedReceipts(8, InboxSellouts.MAX_RECEIPTS + 1))
                .thenReturn(Collections.nCopies(InboxSellouts.MAX_RECEIPTS + 1, first));
        when(inbox.receiptsAndSellouts(List.of(new Owner(8, 11_000)), List.of(8L)))
                .thenReturn(
                        List.of(
                                new ReceiptRow(8, 11_000L, last.claimId()),
                                new ReceiptRow(8, null, null)));
        when(inbox.receiptsAndSellouts(List.of(new Owner(8, 2)), List.of(8L)))
                .thenReturn(List.of(new ReceiptRow(8, null, null)));
        when(inbox.receiptsAndSellouts(List.of(new Owner(9, 4)), List.of(9L)))
                .thenReturn(List.of(new ReceiptRow(9, null, null)));
        when(inbox.sealedReceipts(9, InboxSellouts.MAX_RECEIPTS + 1)).thenReturn(List.of(first));
        try (var lookup =
                new InboxReceiptLookup(
                        inbox, metrics, 5_000, true, new InboxSellouts(inbox, metrics))) {
            assertThat(check(lookup, 8, 11_000)).isTrue();
            assertThat(lookup.receipt(8, 2, ClaimCommand.idFor(8, 2)))
                    .isEqualTo(InboxReceiptLookup.Receipt.SOLD_OUT);
            verify(inbox, times(2)).receiptsAndSellouts(anyList(), anyList());
            verify(inbox).sealedReceipts(8, InboxSellouts.MAX_RECEIPTS + 1);
            verify(inbox, times(0)).existing(anyLong(), anyList());
            assertThatThrownBy(() -> check(lookup, 9, 4))
                    .isInstanceOfSatisfying(
                            BusinessException.class,
                            e -> assertThat(e.code()).isEqualTo(ErrorCode.RESULT_UNKNOWN));
        }
    }

    @Test
    void drainsBoundedBatchesAndSeparatesTheSameUserAcrossCampaigns() throws Exception {
        blockFirstQuery();
        try (var clients = Executors.newVirtualThreadPerTaskExecutor();
                var lookup = new InboxReceiptLookup(inbox, metrics, 5_000, true)) {
            var results = new ArrayList<Future<Boolean>>();
            results.add(clients.submit(() -> check(lookup, 1, 0)));
            assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();
            for (long u = 1; u <= 129; u++) {
                long user = u;
                results.add(clients.submit(() -> check(lookup, 1, user)));
            }
            results.add(clients.submit(() -> check(lookup, 2, 1)));
            waitForDepth(130);
            release.countDown();
            for (var result : results) assertThat(result.get(2, TimeUnit.SECONDS)).isTrue();
            var rows = metrics.get("vf.claim.inbox.admission.lookup.rows").summary();
            assertThat(rows.max()).isEqualTo(64);
            assertThat(rows.totalAmount()).isEqualTo(131);
        }
    }

    @Test
    void saturationAndShutdownNeverReturnAnUnverifiedNegative() throws Exception {
        blockFirstQuery();
        try (var clients = Executors.newVirtualThreadPerTaskExecutor();
                var lookup = new InboxReceiptLookup(inbox, metrics, 5_000, true)) {
            var results = new ArrayList<Future<Boolean>>();
            results.add(clients.submit(() -> check(lookup, 1, 0)));
            assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();
            for (long u = 1; u <= 256; u++) {
                long user = u;
                results.add(clients.submit(() -> check(lookup, 1, user)));
            }
            waitForDepth(256);
            assertThatThrownBy(() -> check(lookup, 1, 257))
                    .isInstanceOfSatisfying(
                            BusinessException.class,
                            error -> assertThat(error.code()).isEqualTo(ErrorCode.RESULT_UNKNOWN));
            assertThat(metrics.get("vf.claim.inbox.admission.lookup.overloaded").counter().count())
                    .isOne();
            lookup.close();
            for (var result : results) {
                assertThatThrownBy(() -> result.get(2, TimeUnit.SECONDS))
                        .cause()
                        .isInstanceOfSatisfying(
                                BusinessException.class,
                                error ->
                                        assertThat(error.code())
                                                .isEqualTo(ErrorCode.RESULT_UNKNOWN));
            }
            waitForDepth(0);
        }
    }

    @Test
    void aTimedOutLookupDoesNotPoisonTheNextRequest() throws Exception {
        blockFirstQuery();
        try (var clients = Executors.newVirtualThreadPerTaskExecutor();
                var lookup = new InboxReceiptLookup(inbox, metrics, 300, true)) {
            var first = clients.submit(() -> check(lookup, 1, 0));
            assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> first.get(2, TimeUnit.SECONDS))
                    .cause()
                    .isInstanceOfSatisfying(
                            BusinessException.class,
                            error -> assertThat(error.code()).isEqualTo(ErrorCode.RESULT_UNKNOWN));
            assertThat(metrics.get("vf.claim.inbox.admission.lookup.timeouts").counter().count())
                    .isOne();
            release.countDown();
            assertThat(check(lookup, 1, 0)).isTrue();
        }
    }
}
