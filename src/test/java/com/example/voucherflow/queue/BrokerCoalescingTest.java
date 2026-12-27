package com.example.voucherflow.queue;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.infrastructure.RocketMqRuntime;
import com.example.voucherflow.queue.ClaimQueueGateway.Submission;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.dao.DataAccessResourceFailureException;

/** 将网络应答、持久确认和租约交接分别停在确定的位置，检查等待者的权限和资源归还。 */
@Timeout(15)
class BrokerCoalescingTest {
    private static final long CAMPAIGN = 12;
    private static final long OWNER = 81;
    private static final UUID ID = ClaimCommand.idFor(CAMPAIGN, OWNER);
    private final ExecutorService requests = Executors.newVirtualThreadPerTaskExecutor();
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final RocketMqRuntime sender = mock(RocketMqRuntime.class);
    private final BrokerClaimAdmissions admissions = mock(BrokerClaimAdmissions.class);
    private final ClaimQueueBudget budget = mock(ClaimQueueBudget.class);
    private final ClaimTickets tickets = mock(ClaimTickets.class);
    private final AtomicLong now = new AtomicLong(System.currentTimeMillis());
    private ClaimQueueGateway gateway;

    private void configure(int waitMillis, int perClaim, int total) {
        var beans = new StaticListableBeanFactory();
        beans.addBean("producer", sender);
        when(sender.ready()).thenReturn(true);
        when(admissions.leaseMillis()).thenReturn(9000L);
        when(admissions.begin(any(), any())).thenReturn(BrokerClaimAdmissions.Action.SEND);
        when(budget.reserveForSubmit(eq(CAMPAIGN), any())).thenReturn(Optional.of("token"));
        when(tickets.sign(ID, OWNER)).thenReturn("owner-ticket");
        var clock = mock(Clock.class);
        when(clock.millis()).thenAnswer(call -> now.get());
        when(clock.instant()).thenAnswer(call -> Instant.ofEpochMilli(now.get()));
        var poll = mock(ClaimPollDelay.class);
        when(poll.firstSeconds(ID, 0)).thenReturn(2);
        gateway =
                new ClaimQueueGateway(
                        beans.getBeanProvider(RocketMqRuntime.class),
                        admissions,
                        budget,
                        tickets,
                        poll,
                        clock,
                        metrics,
                        true,
                        waitMillis,
                        perClaim,
                        total);
    }

    @AfterEach
    void close() throws Exception {
        requests.shutdownNow();
        assertThat(requests.awaitTermination(5, SECONDS)).isTrue();
        metrics.close();
        if (gateway != null) {
            assertThat(gateway.activeWaiters()).isZero();
            assertThat(gateway.inFlight()).isZero();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void sharedReceiptRequiresDurableConfirmation(boolean fail) throws Exception {
        configure(1000, 2, 2);
        var writing = new Gate();
        doAnswer(
                        call -> {
                            writing.block();
                            if (fail)
                                throw new DataAccessResourceFailureException(
                                        "confirmation unavailable");
                            return null;
                        })
                .when(admissions)
                .confirm(ID);
        var owner = submit(OWNER);
        writing.awaitEntry();
        var waiter = submit(OWNER);
        awaitWaiter();
        assertThat(waiter.isDone()).isFalse();
        verifyNoInteractions(tickets);
        verify(budget, never()).confirmed(CAMPAIGN, ID, "token", false);
        writing.proceed();
        if (fail) {
            assertUnknown(owner);
            assertUnknown(waiter);
            verifyNoInteractions(tickets);
            verify(budget, never()).confirmed(CAMPAIGN, ID, "token", false);
        } else {
            var receipt = owner.get(3, SECONDS);
            assertThat(waiter.get(3, SECONDS)).isEqualTo(receipt);
            assertThat(receipt.receipt().ticket()).isEqualTo("owner-ticket");
            assertThat(receipt.receipt().status()).isEqualTo("QUEUED");
            assertThat(receipt.retryAfterSeconds()).isEqualTo(2);
            verify(budget).confirmed(CAMPAIGN, ID, "token", false);
        }
        verify(budget).reserveForSubmit(CAMPAIGN, ID);
        verify(admissions).begin(any(), any());
        verify(sender).send(any());
        verify(admissions, never()).release(any(), any());
        verify(budget, never()).completed(CAMPAIGN, ID);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void senderFailureReleasesOnlyItsLeaseAndWaitersDoNotRetryOnTheirOwn(boolean cancelled)
            throws Exception {
        configure(1000, 1, 1);
        var pending = new Gate();
        var failure =
                cancelled
                        ? new CancellationException()
                        : new BusinessException(ErrorCode.SYSTEM_BUSY);
        doAnswer(
                        call -> {
                            pending.block();
                            throw failure;
                        })
                .when(sender)
                .send(any());
        var owner = submit(OWNER);
        pending.awaitEntry();
        var waiter = submit(OWNER);
        awaitWaiter();
        pending.proceed();
        assertThatThrownBy(() -> owner.get(3, SECONDS)).hasCause(failure);
        assertUnknown(waiter);
        verify(admissions).release(eq(ID), any());
        verify(admissions, never()).confirm(any());
        verify(sender).send(any());
        verifyNoInteractions(tickets);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 40})
    void timeoutAndDisabledWaitingLeaveTheOriginalSendAlone(int waitMillis) throws Exception {
        configure(waitMillis, 1, 1);
        var sending = holdSender();
        var owner = submit(OWNER);
        sending.awaitEntry();
        assertUnknown(submit(OWNER));
        assertThat(metrics.get("vf.claim.queue.share.timeout").counter().count())
                .isEqualTo(waitMillis == 0 ? 0 : 1);
        assertThat(metrics.get("vf.claim.queue.share.limited").counter().count())
                .isEqualTo(waitMillis == 0 ? 1 : 0);
        assertThat(gateway.activeWaiters()).isZero();
        assertThat(owner.isDone()).isFalse();
        verify(admissions, never()).release(any(), any());
        sending.proceed();
        assertThat(owner.get(3, SECONDS).receipt().claimId()).isEqualTo(ID.toString());
        verify(sender).send(any());
    }

    @Test
    void matchingReceiptIdWithADifferentEngineMustNotJoin() throws Exception {
        configure(1000, 1, 1);
        when(sender.unitPoolProducerEnabled()).thenReturn(true);
        var sending = holdSender();
        var owner = submit(OWNER);
        sending.awaitEntry();
        // 编号只由活动和用户决定。同号仍须核对引擎版本，不能借用另一条发送通道的确认。
        assertUnknown(
                requests.submit(() -> gateway.submit(CAMPAIGN, OWNER, ClaimCommand.UNIT_POOL)));
        assertThat(metrics.get("vf.claim.queue.share.timeout").counter().count()).isZero();
        sending.proceed();
        assertThat(owner.get(3, SECONDS).receipt().claimId()).isEqualTo(ID.toString());
        verify(sender).send(any());
        verify(budget).reserveForSubmit(CAMPAIGN, ID);
    }

    @Test
    void interruptedWaiterKeepsInterruptFlagAndReturnsItsPermit() throws Exception {
        configure(1000, 1, 1);
        var sending = holdSender();
        var owner = submit(OWNER);
        sending.awaitEntry();
        var thread = new AtomicReference<Thread>();
        var cancelled =
                requests.submit(
                        () -> {
                            thread.set(Thread.currentThread());
                            assertThatThrownBy(
                                            () ->
                                                    gateway.submit(
                                                            CAMPAIGN, OWNER, ClaimCommand.COUNTER))
                                    .isInstanceOfSatisfying(
                                            BusinessException.class,
                                            ex ->
                                                    assertThat(ex.code())
                                                            .isEqualTo(ErrorCode.RESULT_UNKNOWN));
                            return Thread.currentThread().isInterrupted();
                        });
        awaitWaiter();
        thread.get().interrupt();
        assertThat(cancelled.get(3, SECONDS)).isTrue();
        assertThat(gateway.activeWaiters()).isZero();
        var replacement = submit(OWNER);
        awaitWaiter();
        sending.proceed();
        assertThat(replacement.get(3, SECONDS)).isEqualTo(owner.get(3, SECONDS));
        verify(sender).send(any());
        verify(admissions, never()).release(any(), any());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void limitsApplyToWaitersWithoutBlockingAnotherOwner(int total) throws Exception {
        configure(1000, 1, total);
        var first = new Gate();
        var second = new Gate();
        doAnswer(
                        call -> {
                            ClaimCommand command = call.getArgument(0);
                            (command.userId() == OWNER ? first : second).block();
                            return null;
                        })
                .when(sender)
                .send(any());
        var a = submit(OWNER);
        first.awaitEntry();
        var b = submit(OWNER + 1);
        second.awaitEntry();
        var waiter = submit(OWNER);
        awaitWaiter();
        // total=1 时另一个号也不得再等，total=2 时同一号仍受单号上限约束。
        assertUnknown(submit(total == 1 ? OWNER + 1 : OWNER));
        assertThat(gateway.activeWaiters()).isOne();
        second.proceed();
        assertThat(b.get(3, SECONDS).receipt().claimId())
                .isEqualTo(ClaimCommand.idFor(CAMPAIGN, OWNER + 1).toString());
        assertThat(a.isDone()).isFalse();
        first.proceed();
        assertThat(waiter.get(3, SECONDS)).isEqualTo(a.get(3, SECONDS));
        verify(sender, times(2)).send(any());
    }

    @Test
    void lateAckCannotClearTheReplacementOrCompleteItsWaiters() throws Exception {
        configure(1000, 2, 2);
        var previous = new Gate();
        var replacement = new Gate();
        var sends = new AtomicInteger();
        doAnswer(
                        call -> {
                            (sends.incrementAndGet() == 1 ? previous : replacement).block();
                            return null;
                        })
                .when(sender)
                .send(any());
        var oldOwner = submit(OWNER);
        previous.awaitEntry();
        now.addAndGet(9001);
        var newOwner = submit(OWNER);
        replacement.awaitEntry();
        var waiter = submit(OWNER);
        awaitWaiter();
        previous.proceed();
        assertThat(oldOwner.get(3, SECONDS).receipt().claimId()).isEqualTo(ID.toString());
        assertThat(gateway.inFlight()).isOne();
        assertThat(waiter.isDone()).isFalse();
        replacement.proceed();
        assertThat(waiter.get(3, SECONDS)).isEqualTo(newOwner.get(3, SECONDS));
        assertThat(sends.get()).isEqualTo(2);
    }

    private Future<Submission> submit(long user) {
        return requests.submit(() -> gateway.submit(CAMPAIGN, user, ClaimCommand.COUNTER));
    }

    private void assertUnknown(Future<Submission> request) {
        assertThatThrownBy(() -> request.get(3, SECONDS))
                .isInstanceOfSatisfying(
                        ExecutionException.class,
                        ex ->
                                assertThat(ex.getCause())
                                        .isInstanceOfSatisfying(
                                                BusinessException.class,
                                                cause ->
                                                        assertThat(cause.code())
                                                                .isEqualTo(
                                                                        ErrorCode.RESULT_UNKNOWN)));
    }

    private void awaitWaiter() {
        await().pollInterval(Duration.ofMillis(5))
                .atMost(Duration.ofSeconds(2))
                .until(() -> gateway.activeWaiters() == 1);
    }

    private Gate holdSender() {
        var gate = new Gate();
        doAnswer(
                        call -> {
                            gate.block();
                            return null;
                        })
                .when(sender)
                .send(any());
        return gate;
    }

    private static final class Gate {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch resume = new CountDownLatch(1);

        void block() throws InterruptedException {
            entered.countDown();
            assertThat(resume.await(6, SECONDS)).isTrue();
        }

        void awaitEntry() throws InterruptedException {
            assertThat(entered.await(3, SECONDS)).isTrue();
        }

        void proceed() {
            resume.countDown();
        }
    }
}
