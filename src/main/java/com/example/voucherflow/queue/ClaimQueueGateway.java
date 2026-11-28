package com.example.voucherflow.queue;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.infrastructure.RocketMqRuntime;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;

@Service
public class ClaimQueueGateway {
    public record Receipt(String claimId, String status, String ticket) {}

    private static final Logger log = LoggerFactory.getLogger(ClaimQueueGateway.class);
    private final ObjectProvider<RocketMqRuntime> broker;
    private final ClaimQueueBudget budget;
    private final ClaimTickets tickets;
    private final Clock clock;
    private final MeterRegistry metrics;

    public ClaimQueueGateway(
            ObjectProvider<RocketMqRuntime> broker,
            ClaimQueueBudget budget,
            ClaimTickets tickets,
            Clock clock,
            MeterRegistry metrics) {
        this.broker = broker;
        this.budget = budget;
        this.tickets = tickets;
        this.clock = clock;
        this.metrics = metrics;
    }

    public Receipt submit(long campaignId, long userId) {
        var sender = broker.getIfAvailable();
        if (sender == null || !sender.ready()) throw new BusinessException(ErrorCode.SYSTEM_BUSY);
        var command = new ClaimCommand(campaignId, userId, clock.instant());
        UUID id = command.claimId();
        var reservation = budget.reserve(id);
        if (reservation.isPresent()) {
            metrics.timer("vf.claim.queue.broker.ack.time").record(() -> sender.send(command));
            metrics.counter("vf.claim.queue.accepted").increment();
            try {
                budget.confirmed(id, reservation.get());
            } catch (DataAccessException ex) {
                log.warn("Queue admission accounting unavailable after send, claimId={}", id);
            }
        }
        return new Receipt(id.toString(), "QUEUED", tickets.sign(id, userId));
    }
}
