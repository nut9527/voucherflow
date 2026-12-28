package com.example.voucherflow.queue;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.infrastructure.RocketMqRuntime;
import com.example.voucherflow.protection.AdmissionException;
import com.fasterxml.jackson.annotation.JsonInclude;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Clock;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Service
public class ClaimQueueGateway {
    public record Receipt(
            String claimId,
            String status,
            String ticket,
            @JsonInclude(JsonInclude.Include.NON_NULL) String resultWaitUrl) {}

    public record Submission(Receipt receipt, int retryAfterSeconds) {}

    private static final Logger log = LoggerFactory.getLogger(ClaimQueueGateway.class);
    private static final Logger ingressLog = LoggerFactory.getLogger("vf.load.claimIngress");
    private final ObjectProvider<RocketMqRuntime> broker;
    private final BrokerClaimAdmissions admissions;
    private final ClaimQueueBudget budget;
    private final ClaimTickets tickets;
    private final ClaimPollDelay pollDelay;
    private final Clock clock;
    private final boolean resultWaitEnabled;
    private final Timer reserveTime;
    private final Timer brokerAckTime;
    private final Timer confirmTime;
    private final Counter accepted;

    private static final class Attempt {
        final ClaimCommand owner;
        final long until;
        final Semaphore followers;
        final CompletableFuture<Submission> confirmed = new CompletableFuture<>();

        Attempt(ClaimCommand owner, long until, int limit) {
            this.owner = owner;
            this.until = until;
            this.followers = new Semaphore(limit);
        }
    }

    private final ConcurrentHashMap<UUID, Attempt> sending = new ConcurrentHashMap<>();
    private final int waitMillis;
    private final int perClaim;
    private final int total;
    private final Semaphore waitSlots;
    private final Counter shared;
    private final Counter timedOut;
    private final Counter limited;

    public ClaimQueueGateway(
            ObjectProvider<RocketMqRuntime> broker,
            BrokerClaimAdmissions admissions,
            ClaimQueueBudget budget,
            ClaimTickets tickets,
            ClaimPollDelay pollDelay,
            Clock clock,
            MeterRegistry metrics,
            boolean resultWaitEnabled) {
        this(
                broker,
                admissions,
                budget,
                tickets,
                pollDelay,
                clock,
                metrics,
                resultWaitEnabled,
                200,
                16,
                64);
    }

    @Autowired
    public ClaimQueueGateway(
            ObjectProvider<RocketMqRuntime> broker,
            BrokerClaimAdmissions admissions,
            ClaimQueueBudget budget,
            ClaimTickets tickets,
            ClaimPollDelay pollDelay,
            Clock clock,
            MeterRegistry metrics,
            @Value("${voucherflow.messaging.result-wait-enabled:false}") boolean resultWaitEnabled,
            @Value("${voucherflow.messaging.broker-share-wait-ms:200}") int waitMillis,
            @Value("${voucherflow.messaging.broker-share-per-claim:16}") int perClaim,
            @Value("${voucherflow.messaging.broker-share-total:64}") int total) {
        if (waitMillis < 0
                || waitMillis > 1000
                || perClaim < 1
                || perClaim > 64
                || total < 1
                || total > 1024) {
            throw new IllegalArgumentException(
                    "Broker sharing requires 0..1000 ms, 1..64 per claim and 1..1024 total");
        }
        this.waitMillis = waitMillis;
        this.perClaim = perClaim;
        this.total = total;
        this.waitSlots = new Semaphore(total);
        this.broker = broker;
        this.admissions = admissions;
        this.budget = budget;
        this.tickets = tickets;
        this.pollDelay = pollDelay;
        this.clock = clock;
        this.resultWaitEnabled = resultWaitEnabled;
        reserveTime = metrics.timer("vf.claim.queue.reserve.time");
        brokerAckTime = metrics.timer("vf.claim.queue.broker.ack.time");
        confirmTime = metrics.timer("vf.claim.queue.confirm.time");
        accepted = metrics.counter("vf.claim.queue.accepted");
        shared = metrics.counter("vf.claim.queue.share.success");
        timedOut = metrics.counter("vf.claim.queue.share.timeout");
        limited = metrics.counter("vf.claim.queue.share.limited");
        metrics.gauge("vf.claim.queue.share.waiters", this, ClaimQueueGateway::activeWaiters);
        metrics.gauge("vf.claim.queue.share.inflight", this, ClaimQueueGateway::inFlight);
    }

    public Submission submit(long campaignId, long userId, int engineVersion) {
        // 空事务同步也会把意向写入所借的连接绑定到发送结束。入口必须在事务外调用。
        if (TransactionSynchronizationManager.isSynchronizationActive()
                || TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException(
                    "Broker submission requires an independent connection per write");
        }
        var command = new ClaimCommand(campaignId, userId, clock.instant(), engineVersion);
        var sender = broker.getIfAvailable();
        if (sender == null
                || !sender.ready()
                || (command.engineVersion() == ClaimCommand.UNIT_POOL
                        && !sender.unitPoolProducerEnabled())) {
            if (sender == null) throw new BusinessException(ErrorCode.SYSTEM_BUSY);
            return previous(campaignId, userId)
                    .orElseThrow(() -> new BusinessException(ErrorCode.SYSTEM_BUSY));
        }
        UUID id = command.claimId();
        // 只有本轮发起者操作 Redis 预约和主库清单。不同进程仍由清单租约仲裁。
        long now = clock.millis();
        var active = sending.get(id);
        if (active != null && active.until > now) return awaitReceipt(active, command);
        var mine = new Attempt(command, now + admissions.leaseMillis(), perClaim);
        var current =
                sending.compute(id, (key, old) -> old == null || old.until <= now ? mine : old);
        if (current != mine) return awaitReceipt(current, command);
        try {
            var submission = submitOnce(sender, command, id);
            mine.confirmed.complete(submission);
            return submission;
        } catch (RuntimeException | Error failure) {
            mine.confirmed.completeExceptionally(failure);
            throw failure;
        } finally {
            // 旧发送的迟到结果不能移除或唤醒接管者的等待队列。
            sending.remove(id, mine);
        }
    }

    private Submission awaitReceipt(Attempt current, ClaimCommand command) {
        var owner = current.owner;
        if (owner.campaignId() != command.campaignId()
                || owner.userId() != command.userId()
                || !owner.engineVersion().equals(command.engineVersion())) {
            throw new BusinessException(ErrorCode.RESULT_UNKNOWN);
        }
        long remaining = Math.min(waitMillis, current.until - clock.millis());
        if (remaining <= 0 || !current.followers.tryAcquire()) {
            limited.increment();
            throw new BusinessException(ErrorCode.RESULT_UNKNOWN);
        }
        try {
            if (!waitSlots.tryAcquire()) {
                limited.increment();
                throw new BusinessException(ErrorCode.RESULT_UNKNOWN);
            }
            try {
                // 只限制当前调用的等待时间，不能取消其他调用共享的结果或原发送。
                var result = current.confirmed.get(remaining, TimeUnit.MILLISECONDS);
                shared.increment();
                return result;
            } catch (TimeoutException timeout) {
                timedOut.increment();
                throw new BusinessException(ErrorCode.RESULT_UNKNOWN);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new BusinessException(ErrorCode.RESULT_UNKNOWN);
            } catch (ExecutionException | CancellationException failed) {
                throw new BusinessException(ErrorCode.RESULT_UNKNOWN);
            } finally {
                waitSlots.release();
            }
        } finally {
            current.followers.release();
        }
    }

    int activeWaiters() {
        return total - waitSlots.availablePermits();
    }

    int inFlight() {
        return sending.size();
    }

    private Submission submitOnce(RocketMqRuntime sender, ClaimCommand command, UUID id) {
        long campaignId = command.campaignId();
        long userId = command.userId();
        ClaimIngressTiming.mark(ClaimIngressTiming.Stage.RESERVE_START);
        Optional<String> reservation;
        try {
            reservation = reserveTime.record(() -> budget.reserveForSubmit(campaignId, id));
        } catch (AdmissionException rejected) {
            if (rejected.status() != 429) throw rejected;
            // 队列预算满也要找回 Redis 丢失的已确认回执，与入口限流路径一致。
            return previous(campaignId, userId).orElseThrow(() -> rejected);
        } finally {
            ClaimIngressTiming.mark(ClaimIngressTiming.Stage.RESERVED);
        }
        int retryAfter = 1;
        if (reservation.isPresent()) {
            boolean trace = ingressLog.isDebugEnabled();
            long reservedAt = trace ? clock.millis() : 0;
            var action = sendOnce(sender, command, id, UUID.randomUUID());
            long confirmedAt = trace ? clock.millis() : 0;
            try {
                if (action == BrokerClaimAdmissions.Action.DECIDED) {
                    budget.completed(campaignId, id);
                    return receipt(id, userId, retryAfter);
                }
                long rank =
                        confirmTime.record(
                                () ->
                                        budget.confirmed(
                                                campaignId,
                                                id,
                                                reservation.get(),
                                                pollDelay.initialBackoffEnabled()));
                retryAfter = pollDelay.firstSeconds(id, rank);
            } catch (DataAccessException ex) {
                log.warn("Queue admission accounting unavailable after send, claimId={}", id);
            }
            ClaimIngressTiming.mark(ClaimIngressTiming.Stage.CONFIRMED);
            if (trace && action == BrokerClaimAdmissions.Action.SEND) {
                ingressLog.debug(
                        "VF_CLAIM_ACCEPTED {} {} {} {} {} {}",
                        campaignId,
                        userId,
                        command.submittedAt().toEpochMilli(),
                        reservedAt,
                        confirmedAt,
                        clock.millis());
            }
        }
        return receipt(id, userId, retryAfter);
    }

    private BrokerClaimAdmissions.Action sendOnce(
            RocketMqRuntime sender, ClaimCommand command, UUID id, UUID token) {
        BrokerClaimAdmissions.Action action;
        try {
            action = admissions.begin(command, token);
        } catch (DataAccessException ex) {
            log.warn("Cannot record Broker send intent, claimId={}", id);
            throw new BusinessException(ErrorCode.SYSTEM_BUSY);
        }
        if (action != BrokerClaimAdmissions.Action.SEND) return action;
        try {
            brokerAckTime.record(() -> sender.send(command));
        } catch (RuntimeException failure) {
            try {
                admissions.release(id, token);
            } catch (DataAccessException ex) {
                log.warn("Cannot release Broker send lease, claimId={}", id);
            }
            throw failure;
        }
        ClaimIngressTiming.mark(ClaimIngressTiming.Stage.BROKER_ACK);
        try {
            admissions.confirm(id);
        } catch (DataAccessException ex) {
            // Broker 可能已经投递。保留意向和原编号，不发送第二次，不凭 Redis 提前返回 202。
            log.warn("Cannot record Broker confirmation, claimId={}", id);
            throw new BusinessException(ErrorCode.RESULT_UNKNOWN);
        }
        accepted.increment();
        return action;
    }

    public Optional<Submission> previous(long campaignId, long userId) {
        UUID id = ClaimCommand.idFor(campaignId, userId);
        try {
            return budget.previouslyAccepted(campaignId, id)
                            || admissions.previouslyConfirmed(campaignId, userId, id)
                    ? Optional.of(receipt(id, userId, 1))
                    : Optional.empty();
        } catch (DataAccessException ex) {
            throw new BusinessException(ErrorCode.RESULT_UNKNOWN);
        }
    }

    /** SQL 路径在主库确认已持久受理后才使用同一票据格式。 */
    public Submission inboxReceipt(UUID id, long userId) {
        return receipt(id, userId, 1);
    }

    private Submission receipt(UUID id, long userId, int retryAfter) {
        String waitUrl =
                resultWaitEnabled
                        ? ClaimResultController.PATH.replace("{claimId}", id.toString())
                        : null;
        var timing = ClaimIngressTiming.receipt();
        long start = timing != null ? System.nanoTime() : 0;
        String ticket = tickets.sign(id, userId);
        if (timing != null) timing.signed(System.nanoTime() - start);
        return new Submission(new Receipt(id.toString(), "QUEUED", ticket, waitUrl), retryAfter);
    }
}
