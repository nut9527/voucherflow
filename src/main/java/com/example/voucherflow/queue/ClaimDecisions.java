package com.example.voucherflow.queue;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.inventory.InventoryService;
import com.example.voucherflow.inventory.ReservationNotAcquiredException;
import com.example.voucherflow.issuance.ClaimService;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class ClaimDecisions {
    public record Result(
            String claimId, String status, String orderId, String voucherId, String reason) {}

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final ClaimService claims;
    private final InventoryService inventory;
    private final ClaimQueueProperties config;
    private final Clock clock;
    private final MeterRegistry metrics;

    public ClaimDecisions(
            JdbcTemplate jdbc,
            TransactionTemplate tx,
            ClaimService claims,
            InventoryService inventory,
            ClaimQueueProperties config,
            Clock clock,
            MeterRegistry metrics) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.claims = claims;
        this.inventory = inventory;
        this.config = config;
        this.clock = clock;
        this.metrics = metrics;
    }

    public void process(ClaimCommand command) {
        boolean decided;
        try {
            decided = tx.execute(status -> decide(command, status));
        } catch (PessimisticLockingFailureException ex) {
            // MySQL rolls back a deadlock victim. Retry in a fresh transaction before redelivery.
            decided = tx.execute(status -> decide(command, status));
        }
        if (decided) {
            metrics.timer("vf.claim.queue.decision.time")
                    .record(Duration.between(command.submittedAt(), clock.instant()));
        }
    }

    private boolean decide(ClaimCommand command, TransactionStatus transaction) {
        String id = command.claimId().toString();
        jdbc.update(
                """
                INSERT INTO claim_results(claim_id,campaign_id,user_id) VALUES(?,?,?)
                ON DUPLICATE KEY UPDATE claim_id=claim_results.claim_id
                """,
                id,
                command.campaignId(),
                command.userId());
        if (jdbc.queryForObject(
                """
                SELECT order_id IS NOT NULL OR rejection IS NOT NULL
                FROM claim_results WHERE claim_id=? FOR UPDATE
                """,
                Boolean.class,
                id)) {
            return false;
        }

        Object savepoint = transaction.createSavepoint();
        ErrorCode reason;
        try {
            var result =
                    claims.createForUserInCurrentTransaction(
                            command.campaignId(), command.userId());
            jdbc.update(
                    "UPDATE claim_results SET order_id=?,decided_at=UTC_TIMESTAMP(3) WHERE claim_id=?",
                    result.orderId(),
                    id);
            return true;
        } catch (ReservationNotAcquiredException ex) {
            transaction.rollbackToSavepoint(savepoint);
            reason = inventory.reservationFailure(command.campaignId());
        } catch (BusinessException ex) {
            transaction.rollbackToSavepoint(savepoint);
            reason = ex.code();
        }

        boolean finalRejection =
                switch (reason) {
                    case OUT_OF_STOCK,
                                    CAMPAIGN_DISABLED,
                                    CAMPAIGN_ENDED,
                                    CAMPAIGN_NOT_STARTED,
                                    NOT_FOUND ->
                            true;
                    case SUPPLIER_CAPACITY ->
                            !clock.instant()
                                    .isBefore(command.submittedAt().plus(config.queueBudget()));
                    default -> false;
                };
        if (!finalRejection) throw new BusinessException(reason);
        jdbc.update(
                "UPDATE claim_results SET rejection=?,decided_at=UTC_TIMESTAMP(3) WHERE claim_id=?",
                reason.name(),
                id);
        return true;
    }

    public Optional<Result> find(UUID id, long userId) {
        return jdbc
                .query(
                        """
                SELECT r.claim_id, r.rejection, r.order_id, o.status, v.id AS voucher_id
                FROM claim_results r LEFT JOIN fulfillment_orders o ON o.id=r.order_id
                LEFT JOIN user_vouchers v ON v.order_id=o.id WHERE r.claim_id=? AND r.user_id=?
                """,
                        (rs, n) -> {
                            String rejection = rs.getString("rejection");
                            String state =
                                    rejection != null
                                            ? "REJECTED"
                                            : switch (rs.getString("status")) {
                                                case "PENDING", "UNKNOWN" -> "PROCESSING";
                                                case "FULFILLED" -> "FULFILLED";
                                                case "FAILED" -> "FAILED";
                                                default ->
                                                        throw new IllegalStateException(
                                                                "Invalid claim decision");
                                            };
                            return new Result(
                                    rs.getString("claim_id"),
                                    state,
                                    rs.getString("order_id"),
                                    rs.getString("voucher_id"),
                                    rejection);
                        },
                        id.toString(),
                        userId)
                .stream()
                .findFirst();
    }
}
