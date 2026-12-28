package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.example.voucherflow.campaign.CampaignPolicy;
import com.example.voucherflow.campaign.mapper.CampaignMapper;
import com.example.voucherflow.campaign.model.CampaignRow;
import com.example.voucherflow.campaign.model.CampaignStatus;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.protection.AdmissionException;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper.Admission;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper.Existing;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

class ClaimInboxAdmissionTest {
    private static final long CAMPAIGN = 20;
    private static final long USER = 21;
    private static final UUID CLAIM = ClaimCommand.idFor(CAMPAIGN, USER);
    private final ClaimInboxAdmissionMapper inbox = mock(ClaimInboxAdmissionMapper.class);
    private final CampaignMapper campaigns = mock(CampaignMapper.class);
    private final CampaignRow campaign = new CampaignRow();
    private final TransactionTemplate tx = mock(TransactionTemplate.class);
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private ClaimInboxAdmission admission;

    @BeforeEach
    void setup() {
        Instant now = Instant.parse("2026-12-10T00:00:00Z");
        campaign.setClaimDispatch(ClaimDispatch.SQL_INBOX);
        campaign.setStatus(CampaignStatus.ACTIVE);
        campaign.setStartAt(now.minusSeconds(60));
        campaign.setEndAt(now.plusSeconds(60));
        when(campaigns.shareById(CAMPAIGN)).thenReturn(Optional.of(campaign));
        when(inbox.existing(CAMPAIGN, List.of(USER))).thenReturn(List.of());
        when(inbox.lockFreeSlots(CAMPAIGN, 1)).thenReturn(List.of(1));
        when(inbox.occupySlots(CAMPAIGN, List.of(1))).thenReturn(1);
        when(inbox.insert(CAMPAIGN, List.of(new Admission(USER, CLAIM.toString(), 1))))
                .thenReturn(1);
        admission =
                new ClaimInboxAdmission(
                        inbox,
                        campaigns,
                        new CampaignPolicy(),
                        tx,
                        queueProperties("inbox-admission-test-secret-at-least-32-bytes"),
                        Clock.fixed(now, ZoneOffset.UTC),
                        metrics,
                        true,
                        16,
                        5);
    }

    @AfterEach
    void close() {
        admission.stop();
    }

    @Test
    void neverReturnsAReceiptWhileTheTransactionIsStillCommitting() throws Exception {
        var wakeup = mock(InboxWakeup.class);
        admission.setWakeup(wakeup);
        doThrow(new IllegalStateException("signal lost")).when(wakeup).committed(CAMPAIGN, 1);
        var commitStarted = new CountDownLatch(1);
        var canCommit = new CountDownLatch(1);
        when(tx.execute(any()))
                .thenAnswer(
                        call -> {
                            TransactionCallback<?> work = call.getArgument(0);
                            Object result = work.doInTransaction(new SimpleTransactionStatus());
                            commitStarted.countDown();
                            assertThat(canCommit.await(3, TimeUnit.SECONDS)).isTrue();
                            return result;
                        });
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var receipt = clients.submit(() -> admission.submit(CAMPAIGN, USER));
            try {
                assertThat(commitStarted.await(3, TimeUnit.SECONDS)).isTrue();
                assertThat(receipt.isDone()).isFalse();
                verify(wakeup, never()).committed(anyLong(), anyInt());
            } finally {
                canCommit.countDown();
            }
            assertThat(receipt.get(3, TimeUnit.SECONDS)).isEqualTo(CLAIM);
        }
        admission.stop();
        verify(wakeup).committed(CAMPAIGN, 1);
    }

    @Test
    void throttledRetryObservesOnlyTheOriginalCommitAndCannotWithdrawIt() throws Exception {
        var committing = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(tx.execute(any()))
                .thenAnswer(
                        call -> {
                            TransactionCallback<?> work = call.getArgument(0);
                            Object result = work.doInTransaction(new SimpleTransactionStatus());
                            committing.countDown();
                            assertThat(release.await(3, TimeUnit.SECONDS)).isTrue();
                            return result;
                        });
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var original = clients.submit(() -> admission.submit(CAMPAIGN, USER));
            try {
                assertThat(committing.await(2, TimeUnit.SECONDS)).isTrue();
                assertThat(admission.recoverAfterThrottle(CAMPAIGN, USER + 1)).isFalse();
                assertThatThrownBy(() -> admission.recoverAfterThrottle(CAMPAIGN, USER))
                        .isInstanceOfSatisfying(
                                BusinessException.class,
                                error ->
                                        assertThat(error.code())
                                                .isEqualTo(ErrorCode.RESULT_UNKNOWN));
                assertThat(original.isDone()).isFalse();
                var retry = clients.submit(() -> admission.recoverAfterThrottle(CAMPAIGN, USER));
                var joined = metrics.get("vf.claim.inbox.admission.replay.joined").counter();
                org.awaitility.Awaitility.await()
                        .pollInterval(Duration.ofMillis(1))
                        .atMost(Duration.ofSeconds(1))
                        .until(() -> joined.count() == 2);
                assertThat(retry.isDone()).isFalse();
                release.countDown();
                assertThat(retry.get(1, TimeUnit.SECONDS)).isTrue();
                assertThat(original.get(1, TimeUnit.SECONDS)).isEqualTo(CLAIM);
            } finally {
                release.countDown();
            }
        }
        verify(inbox).insert(eq(CAMPAIGN), anyList());
        verify(inbox).previouslyAccepted(CAMPAIGN, USER, CLAIM.toString());
    }

    @Test
    void integratedFreshBatchSkipsStandaloneReadsAndRechecksAnAmbiguousCommit() {
        var meters = new SimpleMeterRegistry();
        var peer =
                new ClaimInboxAdmission(
                        inbox,
                        campaigns,
                        new CampaignPolicy(),
                        tx,
                        queueProperties("inbox-admission-test-secret-at-least-32-bytes"),
                        Clock.fixed(Instant.parse("2026-12-10T00:00:00Z"), ZoneOffset.UTC),
                        meters,
                        true,
                        32,
                        5,
                        false,
                        true);
        when(campaigns.shareForInbox(CAMPAIGN, List.of(USER)))
                .thenReturn(Optional.of(new CampaignMapper.InboxLookup(campaign, false)));
        when(inbox.existing(CAMPAIGN, List.of(USER)))
                .thenReturn(List.of(new Existing(USER, CLAIM.toString())));
        failAfterCommitAttempt();
        try {
            assertThat(peer.submit(CAMPAIGN, USER)).isEqualTo(CLAIM);
            verify(campaigns, never()).shareById(anyLong());
            verify(inbox).insert(eq(CAMPAIGN), anyList());
            // Only the primary read after the ambiguous commit should load the full identity.
            verify(inbox).existing(CAMPAIGN, List.of(USER));
            assertThat(meters.get("vf.claim.inbox.admission.combined").counter().count()).isOne();
            assertThat(meters.get("vf.claim.inbox.admission.fresh").counter().count()).isOne();
        } finally {
            peer.stop();
        }
    }

    @Test
    void ambiguousCommitIsResolvedByExactIdentityFromThePrimary() {
        var wakeup = mock(InboxWakeup.class);
        admission.setWakeup(wakeup);
        when(inbox.existing(CAMPAIGN, List.of(USER)))
                .thenReturn(List.of(), List.of(new Existing(USER, CLAIM.toString())));
        failAfterCommitAttempt();

        assertThat(admission.submit(CAMPAIGN, USER)).isEqualTo(CLAIM);
        assertRejections(0, 0);
        admission.stop();
        verify(wakeup, never()).committed(anyLong(), anyInt());
    }

    @Test
    void ambiguousCommitWithNoMatchingPrimaryRecordReturnsUnknown() {
        when(inbox.existing(CAMPAIGN, List.of(USER)))
                .thenReturn(
                        List.of(),
                        List.of(
                                new Existing(
                                        USER, ClaimCommand.idFor(CAMPAIGN, USER + 1).toString())));
        failAfterCommitAttempt();

        assertThatThrownBy(() -> admission.submit(CAMPAIGN, USER))
                .isInstanceOfSatisfying(
                        BusinessException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ErrorCode.RESULT_UNKNOWN));
        assertRejections(0, 0);
    }

    @Test
    void countsEveryRejectedSubmitWhenNoSlotsOrDurableReceiptExist() {
        noFreeSlots();
        for (int calls = 1; calls <= 2; calls++) {
            assertThatThrownBy(() -> admission.submit(CAMPAIGN, USER))
                    .isInstanceOfSatisfying(
                            AdmissionException.class,
                            error -> {
                                assertThat(error.status()).isEqualTo(429);
                                assertThat(error.retryAfterSeconds()).isEqualTo(1);
                            });
            assertRejections(0, calls);
        }
    }

    @Test
    void noSlotIsNotARejectionWhenThePrimaryRecheckFindsTheOriginalReceipt() {
        noFreeSlots();
        when(inbox.existing(CAMPAIGN, List.of(USER)))
                .thenReturn(List.of())
                .thenReturn(List.of(new Existing(USER, CLAIM.toString())));

        assertThat(admission.submit(CAMPAIGN, USER)).isEqualTo(CLAIM);
        assertRejections(0, 0);
    }

    private void noFreeSlots() {
        when(inbox.lockFreeSlots(CAMPAIGN, 1)).thenReturn(List.of());
        when(tx.execute(any()))
                .thenAnswer(
                        call -> {
                            TransactionCallback<?> work = call.getArgument(0);
                            return work.doInTransaction(new SimpleTransactionStatus());
                        });
    }

    private void assertRejections(int queueFull, int slotsUnavailable) {
        String name = "vf.claim.inbox.admission.rejected";
        assertThat(metrics.get(name).tag("reason", "queue_full").counter().count())
                .isEqualTo(queueFull);
        assertThat(metrics.get(name).tag("reason", "slots_unavailable").counter().count())
                .isEqualTo(slotsUnavailable);
        assertThat(metrics.get(name).tag("reason", "stopping").counter().count()).isZero();
    }

    @Test
    void timeoutWithdrawsOnlyWaitingWritesAndPreservesPreviouslyCommittedReceipts()
            throws Exception {
        var meters = new SimpleMeterRegistry();
        var config =
                new ClaimQueueProperties(
                        false,
                        false,
                        "",
                        false,
                        "",
                        "",
                        "inbox-admission-test-secret-at-least-32-bytes",
                        1,
                        80,
                        80,
                        Duration.ofSeconds(1),
                        Duration.ofMillis(700));
        var batched =
                new ClaimInboxAdmission(
                        inbox,
                        campaigns,
                        new CampaignPolicy(),
                        tx,
                        config,
                        Clock.fixed(Instant.parse("2026-12-10T00:00:00Z"), ZoneOffset.UTC),
                        meters,
                        true,
                        1,
                        0,
                        true);
        var started = new CountDownLatch(4);
        var release = new CountDownLatch(1);
        long replay = USER + 1;
        when(inbox.existing(eq(CAMPAIGN), anyList()))
                .thenAnswer(
                        call -> {
                            List<Long> users = call.getArgument(1);
                            return users.stream()
                                    .filter(user -> user != USER)
                                    .map(
                                            user ->
                                                    new Existing(
                                                            user,
                                                            ClaimCommand.idFor(CAMPAIGN, user)
                                                                    .toString()))
                                    .toList();
                        });
        when(tx.execute(any()))
                .thenAnswer(
                        call -> {
                            started.countDown();
                            if (!release.await(5, TimeUnit.SECONDS))
                                throw new IllegalStateException("blocked writer");
                            TransactionCallback<?> work = call.getArgument(0);
                            return work.doInTransaction(new SimpleTransactionStatus());
                        });
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            try {
                var writing = new ArrayList<Future<UUID>>();
                for (long i = 2; i < 6; i++) {
                    long user = USER + i;
                    writing.add(clients.submit(() -> batched.submit(CAMPAIGN, user)));
                }
                assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();
                var missing = clients.submit(() -> batched.submit(CAMPAIGN, USER));
                var old = clients.submit(() -> batched.submit(CAMPAIGN, replay));
                var joined = clients.submit(() -> batched.submit(CAMPAIGN, replay));
                assertThatThrownBy(() -> missing.get(3, TimeUnit.SECONDS))
                        .cause()
                        .isInstanceOfSatisfying(
                                BusinessException.class,
                                error ->
                                        assertThat(error.code())
                                                .isEqualTo(ErrorCode.RESULT_UNKNOWN));
                assertThat(old.get(2, TimeUnit.SECONDS))
                        .isEqualTo(ClaimCommand.idFor(CAMPAIGN, replay));
                assertThat(joined.get(2, TimeUnit.SECONDS)).isEqualTo(old.get());
                for (int i = 0; i < writing.size(); i++) {
                    assertThat(writing.get(i).get(2, TimeUnit.SECONDS))
                            .isEqualTo(ClaimCommand.idFor(CAMPAIGN, USER + 2 + i));
                }
                assertThat(meters.get("vf.claim.inbox.admission.withdrawn").counter().count())
                        .isEqualTo(2);
                assertThat(meters.get("vf.claim.inbox.admission.queue.depth").gauge().value())
                        .isZero();
            } finally {
                release.countDown();
                batched.stop();
            }
        }
        verify(tx, times(4)).execute(any());
        verify(inbox, never()).insert(anyLong(), anyList());
    }

    @Test
    void busyWritersDrainTheExistingFifoInBatchesWithoutDroppingWaitingRequests() throws Exception {
        withFullQueue(
                admission,
                metrics,
                rejectedUser -> {
                    verifyJoinedReplayWhenFull(rejectedUser + 1);
                    verifyRetryAfterFailedCheck(rejectedUser + 2);
                    assertRejections(0, 0);
                    assertThatThrownBy(() -> admission.submit(CAMPAIGN, rejectedUser))
                            .isInstanceOfSatisfying(
                                    AdmissionException.class,
                                    error -> assertThat(error.status()).isEqualTo(429));
                    assertRejections(1, 0);
                });
        assertRejections(1, 0);
    }

    @Test
    void integratedMixedBatchReservesOnlyTheMissingUsersSlot() throws Exception {
        var meters = new SimpleMeterRegistry();
        var batched =
                new ClaimInboxAdmission(
                        inbox,
                        campaigns,
                        new CampaignPolicy(),
                        tx,
                        queueProperties("inbox-admission-test-secret-at-least-32-bytes"),
                        Clock.fixed(Instant.parse("2026-12-10T00:00:00Z"), ZoneOffset.UTC),
                        meters,
                        true,
                        32,
                        5,
                        false,
                        true);
        when(campaigns.shareForInbox(eq(CAMPAIGN), anyList()))
                .thenReturn(Optional.of(new CampaignMapper.InboxLookup(campaign, true)));
        // Four writers are blocked. The next 256 callers form eight full batches on release.
        long fresh = USER + 4;
        var row = new Admission(fresh, ClaimCommand.idFor(CAMPAIGN, fresh).toString(), 1);
        when(inbox.insert(CAMPAIGN, List.of(row))).thenReturn(1);
        try {
            withFullQueue(
                    batched,
                    meters,
                    ignored ->
                            when(inbox.existing(eq(CAMPAIGN), anyList()))
                                    .thenAnswer(
                                            call -> {
                                                List<Long> users = call.getArgument(1);
                                                return users.stream()
                                                        .filter(user -> user != fresh)
                                                        .map(
                                                                user ->
                                                                        new Existing(
                                                                                user,
                                                                                ClaimCommand.idFor(
                                                                                                CAMPAIGN,
                                                                                                user)
                                                                                        .toString()))
                                                        .toList();
                                            }));
            verify(inbox)
                    .existing(
                            eq(CAMPAIGN),
                            argThat(users -> users.size() == 32 && users.contains(fresh)));
            verify(inbox).lockFreeSlots(CAMPAIGN, 1);
            verify(inbox).insert(CAMPAIGN, List.of(row));
            verify(campaigns, never()).shareById(anyLong());
        } finally {
            batched.stop();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {16, 17, 32})
    void drainsExistingBacklogUpToConfiguredLimit(int size) throws Exception {
        var meters = new SimpleMeterRegistry();
        when(campaigns.shareForInbox(eq(CAMPAIGN), anyList()))
                .thenReturn(Optional.of(new CampaignMapper.InboxLookup(campaign, true)));
        var batched =
                new ClaimInboxAdmission(
                        inbox,
                        campaigns,
                        new CampaignPolicy(),
                        tx,
                        queueProperties("inbox-admission-test-secret-at-least-32-bytes"),
                        Clock.systemUTC(),
                        meters,
                        true,
                        size,
                        5,
                        false,
                        true);
        var wakeup = mock(InboxWakeup.class);
        batched.setWakeup(wakeup);
        try {
            withFullQueue(batched, meters, ignored -> {});
            assertThat(meters.get("vf.claim.inbox.admission.batch.rows").summary().max())
                    .isEqualTo(size);
        } finally {
            batched.stop();
        }
        // This fixture replays existing rows. There is no new work to advertise.
        verify(wakeup, never()).committed(anyLong(), anyInt());
    }

    @Test
    void rejectsOversizeBatchesAndBacklogModeOnTheBaseline() {
        var config = queueProperties("inbox-admission-test-secret-at-least-32-bytes");
        assertThatThrownBy(
                        () ->
                                new ClaimInboxAdmission(
                                        inbox,
                                        campaigns,
                                        new CampaignPolicy(),
                                        tx,
                                        config,
                                        Clock.systemUTC(),
                                        metrics,
                                        false,
                                        17,
                                        5,
                                        false,
                                        false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                new ClaimInboxAdmission(
                                        inbox,
                                        campaigns,
                                        new CampaignPolicy(),
                                        tx,
                                        config,
                                        Clock.systemUTC(),
                                        metrics,
                                        false,
                                        33,
                                        5,
                                        false,
                                        true))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @FunctionalInterface
    private interface FullQueueChecks {
        void run(long firstOverflowUser) throws Exception;
    }

    private void withFullQueue(
            ClaimInboxAdmission target, SimpleMeterRegistry meters, FullQueueChecks checks)
            throws Exception {
        int writers = 4;
        int queued = 256;
        long rejectedUser = USER + writers + queued;
        var transactionStarted = new Semaphore(0);
        var release = new CountDownLatch(1);
        when(inbox.existing(eq(CAMPAIGN), anyList()))
                .thenAnswer(
                        call -> {
                            List<Long> users = call.getArgument(1);
                            return users.stream()
                                    .map(
                                            user ->
                                                    new Existing(
                                                            user,
                                                            ClaimCommand.idFor(CAMPAIGN, user)
                                                                    .toString()))
                                    .toList();
                        });
        when(tx.execute(any()))
                .thenAnswer(
                        call -> {
                            transactionStarted.release();
                            assertThat(release.await(4, TimeUnit.SECONDS)).isTrue();
                            TransactionCallback<?> work = call.getArgument(0);
                            return work.doInTransaction(new SimpleTransactionStatus());
                        });
        var queueDepth = meters.get("vf.claim.inbox.admission.queue.depth").gauge();
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var receipts = new ArrayList<Future<UUID>>(writers + queued);
            try {
                for (int i = 0; i < writers; i++) {
                    long user = USER + i;
                    receipts.add(clients.submit(() -> target.submit(CAMPAIGN, user)));
                    assertThat(transactionStarted.tryAcquire(3, TimeUnit.SECONDS)).isTrue();
                }
                for (int i = writers; i < writers + queued; i++) {
                    long user = USER + i;
                    receipts.add(clients.submit(() -> target.submit(CAMPAIGN, user)));
                }
                org.awaitility.Awaitility.await()
                        .atMost(2, TimeUnit.SECONDS)
                        .until(() -> queueDepth.value() == queued);
                checks.run(rejectedUser);
            } finally {
                release.countDown();
            }
            for (int i = 0; i < receipts.size(); i++) {
                assertThat(receipts.get(i).get(3, TimeUnit.SECONDS))
                        .isEqualTo(ClaimCommand.idFor(CAMPAIGN, USER + i));
            }
        }
        assertThat(meters.get("vf.claim.inbox.admission.batch.rows").summary().max())
                .isGreaterThan(1);
    }

    @Test
    void fullQueueSharesReplaysAndChecksOtherUsersTogetherWithoutRejectingUnknownResults()
            throws Exception {
        var meters = new SimpleMeterRegistry();
        var batched =
                new ClaimInboxAdmission(
                        inbox,
                        campaigns,
                        new CampaignPolicy(),
                        tx,
                        queueProperties("inbox-admission-test-secret-at-least-32-bytes"),
                        Clock.fixed(Instant.parse("2026-12-10T00:00:00Z"), ZoneOffset.UTC),
                        meters,
                        true,
                        16,
                        5,
                        true);
        try {
            withFullQueue(batched, meters, user -> verifyBatchedLookups(batched, meters, user));
            assertThat(
                            meters.get("vf.claim.inbox.admission.rejected")
                                    .tag("reason", "queue_full")
                                    .counter()
                                    .count())
                    .isOne();
        } finally {
            batched.stop();
        }
    }

    private void verifyBatchedLookups(
            ClaimInboxAdmission batched, SimpleMeterRegistry meters, long user) throws Exception {
        long replay = user + 1;
        long absent = user + 2;
        long failed = user + 3;
        long mismatch = user + 4;
        var checking = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var id = ClaimCommand.idFor(CAMPAIGN, user);
        var retryId = ClaimCommand.idFor(CAMPAIGN, failed);
        when(inbox.existing(eq(CAMPAIGN), anyList()))
                .thenAnswer(
                        call -> {
                            List<Long> users = call.getArgument(1);
                            return users.stream()
                                    .filter(u -> u != absent)
                                    .map(
                                            u ->
                                                    new Existing(
                                                            u,
                                                            ClaimCommand.idFor(CAMPAIGN, u)
                                                                    .toString()))
                                    .toList();
                        });
        when(inbox.existing(CAMPAIGN, List.of(user)))
                .thenAnswer(
                        call -> {
                            checking.countDown();
                            if (!release.await(3, TimeUnit.SECONDS))
                                throw new IllegalStateException("blocked lookup");
                            return List.of(new Existing(user, id.toString()));
                        });
        when(inbox.existing(CAMPAIGN, List.of(failed)))
                .thenThrow(
                        new org.springframework.dao.DataAccessResourceFailureException(
                                "unavailable"))
                .thenReturn(List.of(new Existing(failed, retryId.toString())));
        when(inbox.existing(CAMPAIGN, List.of(mismatch)))
                .thenReturn(List.of(new Existing(mismatch, id.toString())));
        var depth = meters.get("vf.claim.inbox.admission.lookup.depth").gauge();
        var first = new FutureTask<>(() -> batched.submit(CAMPAIGN, user));
        var joined = new FutureTask<>(() -> batched.submit(CAMPAIGN, user));
        var existing = new FutureTask<>(() -> batched.submit(CAMPAIGN, replay));
        var missing = new FutureTask<>(() -> batched.submit(CAMPAIGN, absent));
        Thread.startVirtualThread(first);
        try {
            assertThat(checking.await(1, TimeUnit.SECONDS)).isTrue();
            var duplicate = Thread.startVirtualThread(joined);
            Thread.startVirtualThread(existing);
            Thread.startVirtualThread(missing);
            org.awaitility.Awaitility.await()
                    .atMost(2, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    duplicate.getState() == Thread.State.TIMED_WAITING
                                            && depth.value() == 2);
        } finally {
            release.countDown();
        }
        assertThat(first.get(1, TimeUnit.SECONDS)).isEqualTo(id);
        assertThat(joined.get(1, TimeUnit.SECONDS)).isEqualTo(id);
        assertThat(existing.get(1, TimeUnit.SECONDS))
                .isEqualTo(ClaimCommand.idFor(CAMPAIGN, replay));
        assertThatThrownBy(() -> missing.get(1, TimeUnit.SECONDS))
                .cause()
                .isInstanceOfSatisfying(
                        AdmissionException.class,
                        error -> assertThat(error.status()).isEqualTo(429));
        verify(inbox).existing(CAMPAIGN, List.of(user));
        verify(inbox)
                .existing(
                        eq(CAMPAIGN),
                        argThat(
                                users ->
                                        users.size() == 2
                                                && users.contains(replay)
                                                && users.contains(absent)));
        for (long unresolved : List.of(failed, mismatch)) {
            assertThatThrownBy(() -> batched.submit(CAMPAIGN, unresolved))
                    .isInstanceOfSatisfying(
                            BusinessException.class,
                            error -> assertThat(error.code()).isEqualTo(ErrorCode.RESULT_UNKNOWN));
        }
        assertThat(batched.submit(CAMPAIGN, failed)).isEqualTo(retryId);
    }

    @Test
    void enabledInboxRequiresASharedTicketSecretEvenWithRocketMqDisabled() {
        assertThatThrownBy(
                        () ->
                                new ClaimInboxAdmission(
                                        inbox,
                                        campaigns,
                                        new CampaignPolicy(),
                                        tx,
                                        queueProperties("short"),
                                        Clock.systemUTC(),
                                        new SimpleMeterRegistry(),
                                        true,
                                        16,
                                        5))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("VF_CLAIM_TICKET_SECRET");
    }

    private void verifyRetryAfterFailedCheck(long user) {
        var id = ClaimCommand.idFor(CAMPAIGN, user);
        when(inbox.previouslyAccepted(CAMPAIGN, user, id.toString()))
                .thenThrow(
                        new org.springframework.dao.DataAccessResourceFailureException(
                                "unavailable"))
                .thenReturn(true);
        assertThatThrownBy(() -> admission.submit(CAMPAIGN, user))
                .isInstanceOfSatisfying(
                        BusinessException.class,
                        error -> assertThat(error.code()).isEqualTo(ErrorCode.SYSTEM_BUSY));
        assertThat(admission.submit(CAMPAIGN, user)).isEqualTo(id);
    }

    private void verifyJoinedReplayWhenFull(long user) throws Exception {
        var id = ClaimCommand.idFor(CAMPAIGN, user);
        var checking = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(inbox.previouslyAccepted(CAMPAIGN, user, id.toString()))
                .thenAnswer(
                        call -> {
                            checking.countDown();
                            return release.await(3, TimeUnit.SECONDS);
                        });
        var first = new FutureTask<>(() -> admission.submit(CAMPAIGN, user));
        var joined = new FutureTask<>(() -> admission.submit(CAMPAIGN, user));
        Thread.startVirtualThread(first);
        try {
            assertThat(checking.await(1, TimeUnit.SECONDS)).isTrue();
            var second = Thread.startVirtualThread(joined);
            // Hold the primary check open until the duplicate is waiting for its result.
            org.awaitility.Awaitility.await()
                    .atMost(1, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    second.getState() == Thread.State.TIMED_WAITING
                                            || joined.isDone());
        } finally {
            release.countDown();
        }
        assertThat(first.get(1, TimeUnit.SECONDS)).isEqualTo(id);
        assertThat(joined.get(1, TimeUnit.SECONDS)).isEqualTo(id);
        verify(inbox).previouslyAccepted(CAMPAIGN, user, id.toString());
    }

    private static ClaimQueueProperties queueProperties(String ticketSecret) {
        return new ClaimQueueProperties(
                false,
                false,
                "",
                false,
                "",
                "",
                ticketSecret,
                1,
                80,
                80,
                Duration.ofSeconds(1),
                Duration.ofSeconds(5));
    }

    private void failAfterCommitAttempt() {
        when(tx.execute(any()))
                .thenAnswer(
                        call -> {
                            TransactionCallback<?> work = call.getArgument(0);
                            work.doInTransaction(new SimpleTransactionStatus());
                            throw new TransactionSystemException("Connection lost during commit");
                        });
    }

    @Test
    void signalsUseFirstQueueTimeAndOnlyAnObservedWaitAfterSuccessfulCommit() {
        var log = (Logger) org.slf4j.LoggerFactory.getLogger("vf.load.inboxBatch");
        var level = log.getLevel();
        var records = new ListAppender<ILoggingEvent>();
        records.start();
        log.addAppender(records);
        try {
            log.setLevel(Level.INFO);
            assertThat(InboxSignalTiming.start()).isNull();
            log.setLevel(Level.DEBUG);
            try (var timing = InboxBatchTiming.start()) {
                assertThat(timing.commitReturnedAt()).isZero();
                long from = System.nanoTime();
                timing.commit(from, from + 7);
                timing.committed();
                assertThat(timing.commitReturnedAt()).isEqualTo(from + 7);
            }
            var normal = InboxSignalTiming.start();
            normal.dequeued(12);
            normal.signaling(31, false, 95, 100);
            normal.returned(20, 125);
            // A joined caller can reach get after the writer has already signaled.
            normal.returned(110, 140);
            normal.returned(20, 99);
            var retry = InboxSignalTiming.start();
            retry.dequeued(15);
            retry.dequeued(125);
            retry.signaling(37, true, 195, 200);
            retry.returned(40, 245);
            InboxSignalTiming.start().returned(50, 300);
            assertThat(records.list)
                    .extracting(ILoggingEvent::getFormattedMessage)
                    .containsExactly(
                            "VF_INBOX_SIGNAL MATCHED 100 12 31 25",
                            "VF_INBOX_SIGNAL READY 140 0 0 0",
                            "VF_INBOX_SIGNAL UNPAIRED 99 0 0 0",
                            "VF_INBOX_SIGNAL RETRIED 200 15 37 45",
                            "VF_INBOX_SIGNAL UNPAIRED 300 0 0 0");
        } finally {
            log.setLevel(level);
            log.detachAppender(records);
            records.stop();
        }
    }

    @Test
    void recordsAnInterruptedInsertBeforeRetryingTheBatch() {
        var log = (Logger) org.slf4j.LoggerFactory.getLogger("vf.load.inboxBatch");
        var level = log.getLevel();
        var records = new ListAppender<ILoggingEvent>();
        records.start();
        log.addAppender(records);
        log.setLevel(Level.DEBUG);
        try {
            when(tx.execute(any()))
                    .thenAnswer(
                            call -> {
                                TransactionCallback<?> work = call.getArgument(0);
                                return work.doInTransaction(new SimpleTransactionStatus());
                            });
            when(inbox.insert(eq(CAMPAIGN), anyList()))
                    .thenThrow(
                            new PessimisticLockingFailureException(
                                    "Deadlock", new SQLException("Deadlock", "40001", 1213)))
                    .thenReturn(1);
            assertThat(admission.submit(CAMPAIGN, USER)).isEqualTo(CLAIM);
            admission.stop(); // Wait for both attempts to finish logging.
            var messages = records.list.stream().map(ILoggingEvent::getFormattedMessage).toList();
            var success =
                    messages.stream()
                            .filter(line -> line.contains(" 2 ok 1 "))
                            .findFirst()
                            .orElseThrow();
            var failed =
                    messages.stream()
                            .filter(line -> line.contains(" 1 deadlock 1 "))
                            .findFirst()
                            .orElseThrow();
            var first = failed.substring(failed.indexOf("VF_INBOX_BATCH ")).split(" ");
            var retry = success.substring(success.indexOf("VF_INBOX_BATCH ")).split(" ");
            assertThat(Long.parseLong(first[11])).isNotNegative();
            // 重试在首轮 finally 记录回滚之前完成，前缀按写线程的实际输出顺序配对。
            assertThat(failed).startsWith("VF_PREV_BATCH_NS " + retry[30] + " ");
            assertThat(first).hasSize(31).containsSequence(CLAIM.toString(), "take");
            assertThat(first[29]).isEqualTo("0");
            assertThat(Long.parseLong(first[28]))
                    .isNotEqualTo(-1L)
                    .isLessThanOrEqualTo(Long.parseLong(first[30]));
            assertThat(retry).hasSize(31).containsSequence(CLAIM.toString(), "take", "-1", "-1");
            assertThat(Long.parseLong(retry[30])).isGreaterThanOrEqualTo(Long.parseLong(first[30]));
            var signal =
                    messages.stream().filter(line -> line.startsWith("VF_INBOX_SIGNAL ")).toList();
            assertThat(signal).hasSize(1);
            var fields = signal.getFirst().split(" ");
            assertThat(fields).hasSize(6);
            assertThat(fields[1]).isIn("RETRIED", "READY");
            if (fields[1].equals("RETRIED")) {
                assertThat(fields[3]).isEqualTo(first[17]);
                assertThat(fields[4]).isEqualTo(retry[13]);
                assertThat(Long.parseLong(fields[5])).isNotNegative();
            }
        } finally {
            log.setLevel(level);
            log.detachAppender(records);
            records.stop();
        }
    }

    @Test
    void retriesTheSameClaimOnceAfterMySqlRollsBackADeadlockVictim() {
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        when(tx.execute(any()))
                .thenAnswer(
                        call -> {
                            var work = (TransactionCallback<?>) call.getArgument(0);
                            Object result = work.doInTransaction(new SimpleTransactionStatus());
                            if (attempts.incrementAndGet() == 1) {
                                throw new PessimisticLockingFailureException(
                                        "Deadlock", new SQLException("Deadlock", "40001", 1213));
                            }
                            return result;
                        });

        assertThat(admission.submit(CAMPAIGN, USER)).isEqualTo(CLAIM);
        assertThat(attempts.get()).isEqualTo(2);
    }
}
