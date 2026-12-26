package com.example.voucherflow.queue;

import java.time.Clock;
import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.infrastructure.RocketMqRuntime;
import com.fasterxml.jackson.annotation.JsonInclude;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

@Service
public class ClaimQueueGateway {
    public record Receipt(String claimId, String status, String ticket,
            @JsonInclude(JsonInclude.Include.NON_NULL) String resultWaitUrl) {
    }

    public record Submission(Receipt receipt, int retryAfterSeconds) {}

    private static final Logger log = LoggerFactory.getLogger(ClaimQueueGateway.class);
    private static final Logger ingressLog = LoggerFactory.getLogger("vf.load.claimIngress");
    private final ObjectProvider<RocketMqRuntime> broker;
    private final ClaimQueueBudget budget;
    private final ClaimTickets tickets;
    private final ClaimPollDelay pollDelay;
    private final Clock clock;
    private final boolean resultWaitEnabled;
    private final Timer reserveTime;
    private final Timer brokerAckTime;
    private final Timer confirmTime;
    private final Counter accepted;

    public ClaimQueueGateway(
            ObjectProvider<RocketMqRuntime> broker,
            ClaimQueueBudget budget,
            ClaimTickets tickets,
            ClaimPollDelay pollDelay,
            Clock clock,
            MeterRegistry metrics,
            @Value("${voucherflow.messaging.result-wait-enabled:false}") boolean resultWaitEnabled) {
        this.broker = broker;
        this.budget = budget;
        this.tickets = tickets;
        this.pollDelay = pollDelay;
        this.clock = clock;
        this.resultWaitEnabled = resultWaitEnabled;
        reserveTime = metrics.timer("vf.claim.queue.reserve.time");
        brokerAckTime = metrics.timer("vf.claim.queue.broker.ack.time");
        confirmTime = metrics.timer("vf.claim.queue.confirm.time");
        accepted = metrics.counter("vf.claim.queue.accepted");
    }

    public Submission submit(long campaignId, long userId, int engineVersion) {
        var command = new ClaimCommand(campaignId, userId, clock.instant(), engineVersion);
        var sender = broker.getIfAvailable();
        if (sender == null || !sender.ready()
                || (command.engineVersion() == ClaimCommand.UNIT_POOL && !sender.unitPoolProducerEnabled())) {
            if (sender == null) throw new BusinessException(ErrorCode.SYSTEM_BUSY);
            return previous(campaignId, userId).orElseThrow(() -> new BusinessException(ErrorCode.SYSTEM_BUSY));
        }
        UUID id = command.claimId();
        ClaimIngressTiming.mark(ClaimIngressTiming.Stage.RESERVE_START);
        Optional<String> reservation;
        try {
            reservation = reserveTime.record(() -> budget.reserveForSubmit(campaignId, id));
        } finally {
            ClaimIngressTiming.mark(ClaimIngressTiming.Stage.RESERVED);
        }
        int retryAfter = 1;
        if (reservation.isPresent()) {
            boolean trace = ingressLog.isDebugEnabled();
            long reservedAt = trace ? clock.millis() : 0;
            brokerAckTime.record(() -> sender.send(command));
            ClaimIngressTiming.mark(ClaimIngressTiming.Stage.BROKER_ACK);
            long confirmedAt = trace ? clock.millis() : 0;
            accepted.increment();
            try {
                long rank = confirmTime.record(
                        () -> budget.confirmed(campaignId, id, reservation.get(), pollDelay.initialBackoffEnabled()));
                retryAfter = pollDelay.firstSeconds(id, rank);
            } catch (DataAccessException ex) {
                log.warn("Queue admission accounting unavailable after send, claimId={}", id);
            }
            ClaimIngressTiming.mark(ClaimIngressTiming.Stage.CONFIRMED);
            if (trace) {
                ingressLog.debug("VF_CLAIM_ACCEPTED {} {} {} {} {} {}", campaignId, userId,
                        command.submittedAt().toEpochMilli(), reservedAt, confirmedAt, clock.millis());
            }
        }
        return receipt(id, userId, retryAfter);
    }

    public Optional<Submission> previous(long campaignId, long userId) {
        UUID id = ClaimCommand.idFor(campaignId, userId);
        return budget.previouslyAccepted(campaignId, id) ? Optional.of(receipt(id, userId, 1)) : Optional.empty();
    }

    /** SQL 路径在主库确认已持久受理后才使用同一票据格式。 */
    public Submission inboxReceipt(UUID id, long userId) {
        return receipt(id, userId, 1);
    }

    private Submission receipt(UUID id, long userId, int retryAfter) {
        String waitUrl = resultWaitEnabled ? ClaimResultController.PATH.replace("{claimId}", id.toString()) : null;
        var timing = ClaimIngressTiming.receipt();
        long start = timing != null ? System.nanoTime() : 0;
        String ticket = tickets.sign(id, userId);
        if (timing != null) timing.signed(System.nanoTime() - start);
        return new Submission(new Receipt(id.toString(), "QUEUED", ticket, waitUrl), retryAfter);
    }
}
