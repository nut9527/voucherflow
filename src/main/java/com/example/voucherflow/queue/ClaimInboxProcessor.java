package com.example.voucherflow.queue;

import com.example.voucherflow.campaign.mapper.CampaignMapper;
import com.example.voucherflow.campaign.model.CampaignRow;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.inventory.StockUnitPool;
import com.example.voucherflow.queue.mapper.ClaimInboxWorkerMapper;
import com.example.voucherflow.queue.mapper.ClaimInboxWorkerMapper.Pending;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

/** 每批在同一事务中完成库存、发券决定、待办终态和容量归还。 */
@Service
final class ClaimInboxProcessor {
    private record Outcome(List<ClaimCommand> completed, boolean confirmSellout, boolean marked) {
        Outcome(List<ClaimCommand> completed, boolean confirmSellout) {
            this(completed, confirmSellout, false);
        }
    }

    private static final Outcome IDLE = new Outcome(List.of(), false);
    private static final Outcome CHECK_SELLOUT = new Outcome(List.of(), true);

    private static final class SlotMismatch extends IllegalStateException {
        final List<Pending> original;

        SlotMismatch(List<Pending> original) {
            super("SQL inbox batch state changed while locked");
            this.original = List.copyOf(original);
        }
    }

    private final CampaignMapper campaigns;
    private final ClaimInboxWorkerMapper inbox;
    private final LocalClaimBatchWriter writer;
    private final StockUnitPool stock;
    private final ClaimDecisions decisions;
    private final InboxResultPublisher publisher;
    private final TransactionTemplate transaction;
    private final boolean protectSellout;
    private final Counter confirmed;
    private final Counter misses;

    ClaimInboxProcessor(
            CampaignMapper campaigns,
            ClaimInboxWorkerMapper inbox,
            LocalClaimBatchWriter writer,
            StockUnitPool stock,
            ClaimDecisions decisions,
            TransactionTemplate template,
            Optional<InboxResultPublisher> publisher,
            MeterRegistry metrics,
            @Value("${voucherflow.messaging.inbox-sellout-enabled:false}") boolean protectSellout) {
        this.campaigns = campaigns;
        this.inbox = inbox;
        this.writer = writer;
        this.stock = stock;
        this.decisions = decisions;
        this.publisher = publisher.orElse(null);
        this.protectSellout = protectSellout;
        confirmed = metrics.counter("vf.claim.inbox.sellout.confirmed");
        misses = metrics.counter("vf.claim.inbox.worker.misses");
        this.transaction = new TransactionTemplate(template.getTransactionManager());
        transaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        transaction.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
    }

    int process(long campaignId, int limit) {
        return process(campaignId, limit, false);
    }

    int processRecovering(long campaignId, int limit) {
        return process(campaignId, limit, true);
    }

    private int process(long campaignId, int limit, boolean recover) {
        if (limit < 1 || limit > ClaimDecisions.MAX_UNIT_POOL_BATCH) {
            throw new IllegalArgumentException("SQL claim worker batch size must be 1..32");
        }
        Outcome outcome;
        try {
            outcome = execute(campaignId, recover, () -> issue(campaignId, limit));
            if (outcome.confirmSellout()) {
                // 不在同一事务内升级活动锁，避免并发 Worker 互等。
                outcome = execute(campaignId, recover, () -> confirmSellout(campaignId, limit));
            }
        } catch (IllegalStateException | DuplicateKeyException unsafe) {
            // 无法证明归属或库存安全。单独提交活动退避，不能把整批改成业务拒绝。
            if (recover)
                transaction.executeWithoutResult(
                        status -> {
                            campaigns.lockById(campaignId).orElseThrow();
                            inbox.pauseCampaign(campaignId);
                        });
            throw unsafe;
        }
        if (outcome.marked()) confirmed.increment();
        if (publisher == null)
            decisions.publishCommittedBatch(ClaimDispatch.SQL_INBOX, outcome.completed());
        else if (!outcome.completed().isEmpty()) publisher.committed(outcome.completed());
        return outcome.completed().size();
    }

    private Outcome execute(long campaignId, boolean recover, Supplier<Outcome> work) {
        if (!recover) return transaction.execute(status -> work.get());
        try {
            return commit(campaignId, work);
        } catch (SlotMismatch mismatch) {
            // execute 已完成回滚。只拆一次，复查仍不能解释的错误交给 Worker 退避。
            return commit(campaignId, () -> recoverLocked(campaignId, mismatch.original));
        }
    }

    private Outcome commit(long campaignId, Supplier<Outcome> work) {
        var attempt =
                new TransactionCallback<Outcome>() {
                    private Outcome candidate;

                    @Override
                    public Outcome doInTransaction(TransactionStatus status) {
                        candidate = work.get();
                        return candidate;
                    }
                };
        for (int retry = 0; ; retry++) {
            try {
                return transaction.execute(attempt);
            } catch (TransactionException | DataAccessException failure) {
                if (attempt.candidate == null) {
                    if (retry == 0 && failure instanceof PessimisticLockingFailureException)
                        continue;
                    throw failure;
                }
                // 事务体已返回，提交应答丢失时只认原号的已提交终态，不能重放本批。
                var ids =
                        attempt.candidate.completed().stream()
                                .map(c -> c.claimId().toString())
                                .toList();
                if (ids.isEmpty() || inbox.confirmedCount(campaignId, ids) != ids.size())
                    throw failure;
                return attempt.candidate;
            }
        }
    }

    private Outcome recoverLocked(long campaignId, List<Pending> original) {
        // 仅异常路径短暂独占本活动，避免复查时先锁槽位、后取库存与并发处理交叉。
        var campaign = requireInboxRoute(campaigns.lockById(campaignId).orElseThrow());
        var batch = inbox.lockOriginal(campaignId, original);
        if (batch.isEmpty()) return IDLE;
        if (!original.containsAll(batch) || inbox.hasDecision(campaignId, batch)) {
            throw new IllegalStateException(
                    "SQL inbox ownership or decision changed during recovery");
        }
        var slots = inbox.lockSlots(campaignId, batch);
        requireRows(slots.size(), batch.size());
        var free = new HashSet<Integer>();
        slots.forEach(
                slot -> {
                    if (!slot.occupied()) free.add(slot.slotId());
                });
        var broken = batch.stream().filter(row -> free.contains(row.slotId())).toList();
        if (!broken.isEmpty()) {
            requireRows(inbox.isolate(campaignId, broken), broken.size());
            inbox.recordIsolation(broken);
        }
        var healthy = batch.stream().filter(row -> !free.contains(row.slotId())).toList();
        if (healthy.isEmpty()) return IDLE;
        var result = issueLocked(campaign, healthy);
        // 当前事务已持有活动排他锁，余量也已在锁内复核，无需再从队首取一批。
        return result.confirmSellout() ? rejectSoldOut(campaignId, healthy) : result;
    }

    private Outcome issue(long campaignId, int limit) {
        if (publisher != null) {
            var locked = inbox.lockDueBatch(campaignId, limit);
            if (locked.isEmpty()) {
                misses.increment();
                return IDLE;
            }
            var batch = locked.get();
            return issueLocked(requireInboxRoute(batch), batch.getPending());
        }
        var campaign = requireInboxRoute(campaigns.shareById(campaignId).orElseThrow());
        var batch = inbox.lockDue(campaignId, limit);
        if (batch.isEmpty()) return IDLE;
        return issueLocked(campaign, batch);
    }

    private Outcome issueLocked(CampaignRow campaign, List<Pending> batch) {
        long campaignId = campaign.getId();
        var commands = commands(campaignId, batch);
        var failure = stock.claimFailure(campaign);
        if (failure != null) return reject(campaignId, batch, commands, failure);

        int issued = writer.writeInboxIssues(campaign, commands);
        if (issued == 0 && !stock.hasRemaining(campaignId)) {
            if (protectSellout && inbox.soldOut(campaignId)) {
                return reject(campaignId, batch, commands, ErrorCode.OUT_OF_STOCK);
            }
            return CHECK_SELLOUT;
        }
        if (issued < batch.size()) defer(campaignId, batch.subList(issued, batch.size()));
        if (issued == 0) return IDLE;
        finish(campaignId, batch, issued);
        return new Outcome(commands.subList(0, issued), false);
    }

    private Outcome confirmSellout(long campaignId, int limit) {
        var campaign = requireInboxRoute(campaigns.lockById(campaignId).orElseThrow());
        var batch = inbox.lockDue(campaignId, limit);
        if (batch.isEmpty()) return IDLE;
        var failure = stock.claimFailure(campaign);
        if (failure != null) return reject(campaignId, batch, commands(campaignId, batch), failure);
        if (stock.hasRemaining(campaignId)) {
            defer(campaignId, batch);
            return IDLE;
        }
        return rejectSoldOut(campaignId, batch);
    }

    private Outcome rejectSoldOut(long campaignId, List<Pending> batch) {
        // 与准入、分配和补货持有的活动共享锁互斥。库存单元和未生成配额均已在本事务复核。
        boolean mark = protectSellout && !inbox.soldOut(campaignId);
        if (mark) requireRows(inbox.confirmSellout(campaignId), 1);
        var rejected =
                reject(campaignId, batch, commands(campaignId, batch), ErrorCode.OUT_OF_STOCK);
        return new Outcome(rejected.completed(), false, mark);
    }

    private Outcome reject(
            long campaignId, List<Pending> batch, List<ClaimCommand> commands, ErrorCode failure) {
        writer.writeInboxRejections(campaignId, commands, failure);
        finish(campaignId, batch, batch.size());
        return new Outcome(commands, false);
    }

    private void finish(long campaignId, List<Pending> original, int completed) {
        var batch = original.subList(0, completed);
        if (publisher != null) {
            // 活动内每个 PENDING 行独占一个席位。两张表各更新 N 行才允许整批提交。
            if (inbox.finishAndRelease(campaignId, batch) != completed * 2)
                throw new SlotMismatch(original);
            return;
        }
        requireRows(inbox.finish(campaignId, batch), batch.size());
        if (inbox.release(campaignId, batch) != completed) throw new SlotMismatch(original);
    }

    private void defer(long campaignId, List<Pending> batch) {
        requireRows(inbox.retryLater(campaignId, batch), batch.size());
    }

    private static CampaignRow requireInboxRoute(CampaignRow campaign) {
        if (campaign.getClaimDispatch() != ClaimDispatch.SQL_INBOX
                || campaign.getClaimMode() != ClaimMode.QUEUED
                || campaign.getFulfillmentMode() != FulfillmentMode.LOCAL
                || campaign.getClaimEngineVersion() != CampaignRow.UNIT_POOL_ENGINE) {
            throw new IllegalStateException("Claim dispatch does not match the SQL inbox worker");
        }
        return campaign;
    }

    private static List<ClaimCommand> commands(long campaignId, List<Pending> batch) {
        return batch.stream()
                .map(
                        pending -> {
                            var command =
                                    new ClaimCommand(
                                            campaignId,
                                            pending.userId(),
                                            pending.acceptedAt(),
                                            ClaimCommand.UNIT_POOL);
                            if (!command.claimId().toString().equals(pending.claimId())) {
                                throw new IllegalStateException(
                                        "SQL inbox claim identity mismatch");
                            }
                            return command;
                        })
                .toList();
    }

    private static void requireRows(int actual, int expected) {
        if (actual != expected)
            throw new IllegalStateException("SQL inbox batch state changed while locked");
    }
}
