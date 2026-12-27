package com.example.voucherflow.queue;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Collections;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BiFunction;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.campaign.mapper.CampaignMapper;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.CampaignRow;
import com.example.voucherflow.inventory.InventoryService;
import com.example.voucherflow.inventory.ReservationNotAcquiredException;
import com.example.voucherflow.inventory.StockUnitPool;
import com.example.voucherflow.issuance.ClaimService;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

@Service
public class ClaimDecisions {
        public static final int MAX_UNIT_POOL_BATCH = 32;
        private static final Logger commitLog = LoggerFactory.getLogger("vf.load.claimCommit");

        public record Result(
                        String claimId, String status, String orderId, String voucherId, String reason) {
        }

        private final JdbcTemplate jdbc;
        private final TransactionTemplate tx;
        private final TransactionTemplate unitTx;
        private final ClaimService claims;
        private final InventoryService inventory;
        private final CampaignMapper campaigns;
        private final StockUnitPool stockUnits;
        private final ClaimQueueProperties config;
        private final Clock clock;
        private final Timer decisionTime;
        private final Counter brokerCommits;
        private final Counter inboxCommits;
        private final LocalClaimBatchWriter localBatch;
        private final ClaimStatusCache statusCache;
        private final ClaimResultSignals signals;

        public ClaimDecisions(
                        JdbcTemplate jdbc,
                        TransactionTemplate tx,
                        ClaimService claims,
                        InventoryService inventory,
                        ClaimQueueProperties config,
                        Clock clock,
                        MeterRegistry metrics,
                        LocalClaimBatchWriter localBatch,
                        ClaimStatusCache statusCache,
                        ClaimResultSignals signals,
                        CampaignMapper campaigns,
                        StockUnitPool stockUnits) {
                this.jdbc = jdbc;
                this.tx = tx;
                this.unitTx = new TransactionTemplate(tx.getTransactionManager());
                unitTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
                unitTx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
                this.claims = claims;
                this.inventory = inventory;
                this.campaigns = campaigns;
                this.stockUnits = stockUnits;
                this.config = config;
                this.clock = clock;
                decisionTime = metrics.timer("vf.claim.queue.decision.time");
                brokerCommits = ClaimQueueMetrics.committed(metrics, ClaimDispatch.BROKER);
                inboxCommits = ClaimQueueMetrics.committed(metrics, ClaimDispatch.SQL_INBOX);
                this.localBatch = localBatch;
                this.statusCache = statusCache;
                this.signals = signals;
        }

        public void process(ClaimCommand command) {
                if (command.engineVersion() == ClaimCommand.UNIT_POOL) {
                        publish(command, processUnit(command));
                        return;
                }
                Result decided;
                try {
                        decided = processOnce(tx, command, this::decide);
                } catch (PessimisticLockingFailureException ex) {
                        // MySQL 检测到死锁后会回滚其中一个事务。先在新事务中重试一次，若仍失败则等待消息重投。
                        decided = processOnce(tx, command, this::decide);
                }
                Result result = decided;
                if (result != null) afterCommit(() -> publish(command, result));
        }

        private void publish(ClaimCommand command, Result decided) {
                if (decided != null) {
                        brokerCommits.increment();
                        recordCommit(command, clock.instant());
                        statusCache.publish(command.userId(), decided);
                        if (!"PROCESSING".equals(decided.status())) signals.publishCommitted(command.claimId());
                }
        }

        public static final class PoolTemporarilyEmpty extends RuntimeException {
                PoolTemporarilyEmpty() {
                        super("No unlocked stock unit is ready", null, false, false);
                }
        }

        private Result processUnit(ClaimCommand command) {
                Instant deadline = command.submittedAt().plus(config.queueBudget());
                for (int attempt = 0; ; attempt++) {
                        try {
                                return processOnce(unitTx, command, this::decideUnit);
                        } catch (PoolTemporarilyEmpty unavailable) {
                                // 跳锁查询已回滚，先用无锁读判断是否值得申请活动排他锁。
                                if (!stockUnits.hasRemaining(command.campaignId())) {
                                        try {
                                                return processOnce(unitTx, command, this::decideUnitSellout);
                                        } catch (PoolTemporarilyEmpty stillAvailable) {
                                                // 排他锁下仍有未发库存，释放锁后回到普通分配。
                                        }
                                }
                                long backoffMillis = 10L << attempt;
                                if (attempt >= 4 || !clock.instant().plusMillis(backoffMillis).isBefore(deadline))
                                        throw unavailable;
                                try {
                                        Thread.sleep(backoffMillis);
                                } catch (InterruptedException interrupted) {
                                        Thread.currentThread().interrupt();
                                        throw unavailable;
                                }
                        }
                }
        }

        private Result decideUnit(ClaimCommand command, TransactionStatus transaction) {
                var campaign = campaigns.shareById(command.campaignId()).orElse(null);
                var failure = unitFailure(campaign);
                if (failure != null) return reject(command.claimId().toString(), failure);
                int bucket = InventoryService.preferredBucket(campaign, command.userId());
                var units = stockUnits.tryAcquire(campaign, bucket, 1);
                if (units.isEmpty()) throw new PoolTemporarilyEmpty();
                var issued = claims.issueUnitInCurrentTransaction(campaign, command.userId(), units.getFirst());
                return fulfill(command.claimId().toString(), issued);
        }

        private Result decideUnitSellout(ClaimCommand command, TransactionStatus transaction) {
                var campaign = stockUnits.lockForSellout(command.campaignId()).orElse(null);
                var failure = unitFailure(campaign);
                if (failure != null) return reject(command.claimId().toString(), failure);
                if (stockUnits.hasRemaining(command.campaignId())) throw new PoolTemporarilyEmpty();
                return reject(command.claimId().toString(), ErrorCode.OUT_OF_STOCK);
        }

        private ErrorCode unitFailure(CampaignRow campaign) {
                if (campaign == null) return ErrorCode.NOT_FOUND;
                if (campaign.getClaimDispatch() != ClaimDispatch.BROKER)
                        throw new IllegalStateException("Claim dispatch does not match the Broker worker");
                if (campaign.getClaimEngineVersion() != CampaignRow.UNIT_POOL_ENGINE)
                        throw new IllegalStateException("Claim engine does not match campaign");
                return stockUnits.claimFailure(campaign);
        }

        public int routingBucket(ClaimCommand command) {
                return localBatch.routingBucket(command);
        }

        /** 已提交全部新决定时返回 true。返回 false 后可对每条消息走原有领取流程。 */
        public boolean tryProcessLocalBatch(List<ClaimCommand> commands) {
                if (commands.size() < 2) return false;
                long campaignId = commands.getFirst().campaignId();
                int engineVersion = commands.getFirst().engineVersion();
                boolean unitPool = engineVersion == ClaimCommand.UNIT_POOL;
                if (commands.size() > (unitPool ? MAX_UNIT_POOL_BATCH : 4)) return false;
                if (commands.stream().anyMatch(c -> c.campaignId() != campaignId || c.engineVersion() != engineVersion)
                                || commands.stream().map(ClaimCommand::userId).distinct().count() != commands.size()) {
                        return false;
                }
                boolean committed = (unitPool ? unitTx : tx).execute(status -> {
                        try {
                                if (localBatch.write(campaignId, commands)) return true;
                        } catch (PessimisticLockingFailureException conflict) {
                                // 写入阶段的锁冲突可以在整批回滚后逐条重试。提交/回滚异常在回调外向上抛出。
                        }
                        status.setRollbackOnly();
                        return false;
                });
                if (committed) {
                        Runnable publish = () -> publishCommittedBatch(ClaimDispatch.BROKER, commands);
                        if (unitPool) publish.run();
                        else afterCommit(publish);
                }
                return committed;
        }

        void publishCommittedBatch(ClaimDispatch dispatch, List<ClaimCommand> commands) {
                if (commands.isEmpty()) return;
                recordCommittedBatch(dispatch, commands);
                publishResults(commands);
        }

        void recordCommittedBatch(ClaimDispatch dispatch, List<ClaimCommand> commands) {
                var committedAt = clock.instant();
                // 两条通道都支持库存单元引擎。由提交方指定通道，按首次决定的行数计数。
                (dispatch == ClaimDispatch.BROKER ? brokerCommits : inboxCommits).increment(commands.size());
                for (var command : commands) recordCommit(command, committedAt);
        }

        ClaimResultSignals.Publication publishResults(List<ClaimCommand> commands) {
                if (statusCache.enabled()) publishBatch(commands);
                if (!signals.enabled()) return ClaimResultSignals.Publication.DISABLED;
                return signals.publishCommitted(commands.stream().map(ClaimCommand::claimId).toList());
        }

        private void recordCommit(ClaimCommand command, Instant committedAt) {
                decisionTime.record(Duration.between(command.submittedAt(), committedAt));
                if (commitLog.isDebugEnabled()) {
                        commitLog.debug("VF_CLAIM_COMMITTED {} {} {}", command.campaignId(), command.userId(),
                                        committedAt.toEpochMilli());
                }
        }

        private Result processOnce(TransactionTemplate transaction, ClaimCommand command,
                        BiFunction<ClaimCommand, TransactionStatus, Result> decide) {
                String id = command.claimId().toString();
                var inserted = transaction.execute(status -> {
                        try {
                                jdbc.update("INSERT INTO claim_results(claim_id,campaign_id,user_id) VALUES(?,?,?)",
                                                id, command.campaignId(), command.userId());
                        } catch (DuplicateKeyException alreadyExists) {
                                // 结束本次事务，释放重复 INSERT 取得的共享锁，再处理并发重投。
                                return null;
                        }
                        // 新插入的行已由本事务独占，直接办理。
                        return decide.apply(command, status);
                });
                if (inserted != null) return inserted;
                return transaction.execute(status -> {
                        boolean decided = jdbc.queryForObject(
                                        """
                                        SELECT order_id IS NOT NULL OR rejection IS NOT NULL FROM claim_results
                                        WHERE campaign_id=? AND user_id=? AND claim_id=? FOR UPDATE
                                        """,
                                        Boolean.class, command.campaignId(), command.userId(), id);
                        if (decided) {
                                return null;
                        }
                        return decide.apply(command, status);
                });
        }

        private Result decide(ClaimCommand command, TransactionStatus transaction) {
                String id = command.claimId().toString();
                Object savepoint = transaction.createSavepoint();
                ErrorCode reason;
                try {
                        var result = claims.createForUserInCurrentTransaction(
                                        command.campaignId(), command.userId());
                        return fulfill(id, result);
                } catch (ReservationNotAcquiredException ex) {
                        transaction.rollbackToSavepoint(savepoint);
                        reason = inventory.reservationFailure(command.campaignId());
                } catch (BusinessException ex) {
                        transaction.rollbackToSavepoint(savepoint);
                        reason = ex.code();
                }

                boolean finalRejection = switch (reason) {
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
                if (!finalRejection)
                        throw new BusinessException(reason);
                return reject(id, reason);
        }

        private Result fulfill(String id, com.example.voucherflow.issuance.FulfillmentDtos.ClaimResult result) {
                jdbc.update("UPDATE claim_results SET order_id=?,decided_at=UTC_TIMESTAMP(3) WHERE claim_id=?",
                                result.orderId(), id);
                return new Result(id, statusName(result.fulfillmentStatus().name()), result.orderId(), result.voucherId(), null);
        }

        private Result reject(String id, ErrorCode reason) {
                jdbc.update(
                                "UPDATE claim_results SET rejection=?,decided_at=UTC_TIMESTAMP(3) WHERE claim_id=?",
                                reason.name(),
                                id);
                return new Result(id, "REJECTED", null, null, reason.name());
        }

        private static final String SELECT_RESULT = """
                        SELECT r.claim_id,r.user_id,r.rejection,r.order_id,o.status,v.id AS voucher_id
                        FROM claim_results r LEFT JOIN fulfillment_orders o ON o.id=r.order_id
                        LEFT JOIN user_vouchers v ON v.order_id=o.id
                        """;

        private static String statusName(String status) {
                return switch (status) {
                        case "PENDING", "UNKNOWN" -> "PROCESSING";
                        case "QUEUED", "FULFILLED", "FAILED" -> status;
                        default -> throw new IllegalStateException("Invalid claim decision");
                };
        }

        private static Result result(ResultSet rs) throws SQLException {
                String rejection = rs.getString("rejection");
                return new Result(rs.getString("claim_id"),
                                rejection == null ? statusName(rs.getString("status")) : "REJECTED",
                                rs.getString("order_id"), rs.getString("voucher_id"), rejection);
        }

        private void afterCommit(Runnable publish) {
                if (TransactionSynchronizationManager.isSynchronizationActive()) {
                        // 由外层事务调用时仍须等到真实提交；回滚时不发布。
                        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                                @Override public void afterCommit() { publish.run(); }
                        });
                } else {
                        publish.run();
                }
        }

        private void publishBatch(List<ClaimCommand> commands) {
                String placeholders = String.join(",", Collections.nCopies(commands.size(), "?"));
                try {
                        // 批写使用数据库生成的订单号和券号。一次取回整批，然后释放连接再访问 Redis。
                        var results = jdbc.query(SELECT_RESULT + "WHERE r.claim_id IN (" + placeholders + ")",
                                        (rs, i) -> new ClaimStatusCache.OwnedResult(rs.getLong("user_id"), result(rs)),
                                        commands.stream().map(c -> c.claimId().toString()).toArray());
                        statusCache.publishBatch(results);
                } catch (DataAccessException ex) {
                        commitLog.warn("Cannot refresh committed batch in claim status cache", ex);
                }
        }

        public Optional<Result> find(UUID id, long userId) {
                return jdbc.query(SELECT_RESULT + """
                                WHERE r.claim_id=? AND r.user_id=? AND (r.order_id IS NOT NULL OR r.rejection IS NOT NULL)
                                UNION ALL
                                SELECT i.claim_id,i.user_id,NULL,NULL,'QUEUED',NULL
                                FROM claim_inbox i
                                WHERE i.claim_id=? AND i.user_id=? AND i.status='PENDING'
                                  AND NOT EXISTS(SELECT 1 FROM claim_results r WHERE r.claim_id=i.claim_id
                                      AND (r.order_id IS NOT NULL OR r.rejection IS NOT NULL))
                                UNION ALL
                                SELECT a.claim_id,a.user_id,NULL,NULL,'QUEUED',NULL
                                FROM broker_claim_admissions a
                                WHERE a.claim_id=? AND a.user_id=? AND a.confirmed_at IS NOT NULL
                                  AND NOT EXISTS(SELECT 1 FROM claim_results r WHERE r.claim_id=a.claim_id
                                      AND (r.order_id IS NOT NULL OR r.rejection IS NOT NULL))
                                LIMIT 1
                                """, (rs, i) -> result(rs), id.toString(), userId, id.toString(), userId, id.toString(), userId)
                                .stream().findFirst();
        }
}
