package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.example.voucherflow.campaign.CampaignPolicy;
import com.example.voucherflow.campaign.mapper.CampaignMapper;
import com.example.voucherflow.campaign.model.CampaignRow;
import com.example.voucherflow.campaign.model.CampaignStatus;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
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
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

class ClaimInboxAdmissionTest {
    private static final long CAMPAIGN = 20;
    private static final long USER = 21;
    private static final UUID CLAIM = ClaimCommand.idFor(CAMPAIGN, USER);
    private final ClaimInboxAdmissionMapper inbox = mock(ClaimInboxAdmissionMapper.class);
    private final CampaignMapper campaigns = mock(CampaignMapper.class);
    private final TransactionTemplate tx = mock(TransactionTemplate.class);
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private ClaimInboxAdmission admission;

    @BeforeEach
    void setup() {
        Instant now = Instant.parse("2026-12-10T00:00:00Z");
        var campaign = new CampaignRow();
        campaign.setClaimDispatch(ClaimDispatch.SQL_INBOX);
        campaign.setStatus(CampaignStatus.ACTIVE);
        campaign.setStartAt(now.minusSeconds(60));
        campaign.setEndAt(now.plusSeconds(60));
        when(campaigns.shareById(CAMPAIGN)).thenReturn(Optional.of(campaign));
        when(inbox.existing(CAMPAIGN, List.of(USER))).thenReturn(List.of());
        when(inbox.lockFreeSlots(CAMPAIGN, 1)).thenReturn(List.of(1));
        when(inbox.occupySlots(CAMPAIGN, List.of(1))).thenReturn(1);
        when(inbox.insert(CAMPAIGN, List.of(new Admission(USER, CLAIM.toString(), 1)))).thenReturn(1);
        admission = new ClaimInboxAdmission(inbox, campaigns, new CampaignPolicy(), tx,
                queueProperties("inbox-admission-test-secret-at-least-32-bytes"),
                Clock.fixed(now, ZoneOffset.UTC), metrics, true, 16, 5);
    }

    @AfterEach
    void close() {
        admission.stop();
    }

    @Test
    void neverReturnsAReceiptWhileTheTransactionIsStillCommitting() throws Exception {
        var commitStarted = new CountDownLatch(1);
        var canCommit = new CountDownLatch(1);
        when(tx.execute(any())).thenAnswer(call -> {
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
            } finally {
                canCommit.countDown();
            }
            assertThat(receipt.get(3, TimeUnit.SECONDS)).isEqualTo(CLAIM);
        }
    }

    @Test
    void ambiguousCommitIsResolvedByExactIdentityFromThePrimary() {
        when(inbox.existing(CAMPAIGN, List.of(USER))).thenReturn(List.of(), List.of(new Existing(USER, CLAIM.toString())));
        failAfterCommitAttempt();

        assertThat(admission.submit(CAMPAIGN, USER)).isEqualTo(CLAIM);
    }

    @Test
    void ambiguousCommitWithNoMatchingPrimaryRecordReturnsUnknown() {
        when(inbox.existing(CAMPAIGN, List.of(USER))).thenReturn(List.of(),
                List.of(new Existing(USER, ClaimCommand.idFor(CAMPAIGN, USER + 1).toString())));
        failAfterCommitAttempt();

        assertThatThrownBy(() -> admission.submit(CAMPAIGN, USER)).isInstanceOfSatisfying(BusinessException.class,
                failure -> assertThat(failure.code()).isEqualTo(ErrorCode.RESULT_UNKNOWN));
    }

    @Test
    void busyWritersDrainTheExistingFifoInBatchesWithoutDroppingWaitingRequests() throws Exception {
        int writers = 4;
        int queued = 24;
        var transactionStarted = new Semaphore(0);
        var release = new CountDownLatch(1);
        when(inbox.existing(eq(CAMPAIGN), anyList())).thenAnswer(call -> {
            List<Long> users = call.getArgument(1);
            return users.stream().map(user -> new Existing(user, ClaimCommand.idFor(CAMPAIGN, user).toString())).toList();
        });
        when(tx.execute(any())).thenAnswer(call -> {
            transactionStarted.release();
            assertThat(release.await(4, TimeUnit.SECONDS)).isTrue();
            TransactionCallback<?> work = call.getArgument(0);
            return work.doInTransaction(new SimpleTransactionStatus());
        });
        var queueDepth = metrics.get("vf.claim.inbox.admission.queue.depth").gauge();
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var receipts = new ArrayList<Future<UUID>>(writers + queued);
            try {
                for (int i = 0; i < writers; i++) {
                    long user = USER + i;
                    receipts.add(clients.submit(() -> admission.submit(CAMPAIGN, user)));
                    assertThat(transactionStarted.tryAcquire(3, TimeUnit.SECONDS)).isTrue();
                }
                for (int i = writers; i < writers + queued; i++) {
                    long user = USER + i;
                    receipts.add(clients.submit(() -> admission.submit(CAMPAIGN, user)));
                }
                long waitUntil = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (queueDepth.value() < queued && System.nanoTime() < waitUntil) Thread.sleep(5);
                assertThat(queueDepth.value()).isEqualTo(queued);
                Thread.sleep(10);
            } finally {
                release.countDown();
            }
            for (int i = 0; i < receipts.size(); i++) {
                assertThat(receipts.get(i).get(3, TimeUnit.SECONDS)).isEqualTo(ClaimCommand.idFor(CAMPAIGN, USER + i));
            }
        }
        assertThat(metrics.get("vf.claim.inbox.admission.batch.rows").summary().max()).isGreaterThan(1);
    }

    @Test
    void enabledInboxRequiresASharedTicketSecretEvenWithRocketMqDisabled() {
        assertThatThrownBy(() -> new ClaimInboxAdmission(inbox, campaigns, new CampaignPolicy(), tx, queueProperties("short"),
                Clock.systemUTC(), new SimpleMeterRegistry(), true, 16, 5))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("VF_CLAIM_TICKET_SECRET");
    }

    private static ClaimQueueProperties queueProperties(String ticketSecret) {
        return new ClaimQueueProperties(false, false, "", false, "", "", ticketSecret, 1, 80, 80,
                Duration.ofSeconds(1), Duration.ofSeconds(5));
    }

    private void failAfterCommitAttempt() {
        when(tx.execute(any())).thenAnswer(call -> {
            TransactionCallback<?> work = call.getArgument(0);
            work.doInTransaction(new SimpleTransactionStatus());
            throw new TransactionSystemException("Connection lost during commit");
        });
    }

    @Test
    void retriesTheSameClaimOnceAfterMySqlRollsBackADeadlockVictim() {
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        when(tx.execute(any())).thenAnswer(call -> {
            var work = (TransactionCallback<?>) call.getArgument(0);
            Object result = work.doInTransaction(new SimpleTransactionStatus());
            if (attempts.incrementAndGet() == 1) {
                throw new PessimisticLockingFailureException("Deadlock", new SQLException("Deadlock", "40001", 1213));
            }
            return result;
        });

        assertThat(admission.submit(CAMPAIGN, USER)).isEqualTo(CLAIM);
        assertThat(attempts.get()).isEqualTo(2);
    }
}
