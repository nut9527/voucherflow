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
import java.util.List;
import java.util.Optional;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionDefinition;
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

    private final CampaignMapper campaigns;
    private final ClaimInboxWorkerMapper inbox;
    private final LocalClaimBatchWriter writer;
    private final StockUnitPool stock;
    private final ClaimDecisions decisions;
    private final InboxResultPublisher publisher;
    private final TransactionTemplate transaction;
    private final boolean protectSellout;
    private final Counter confirmed;

    ClaimInboxProcessor(CampaignMapper campaigns, ClaimInboxWorkerMapper inbox, LocalClaimBatchWriter writer,
            StockUnitPool stock, ClaimDecisions decisions, TransactionTemplate template,
            Optional<InboxResultPublisher> publisher, MeterRegistry metrics,
            @Value("${voucherflow.messaging.inbox-sellout-enabled:false}") boolean protectSellout) {
        this.campaigns = campaigns;
        this.inbox = inbox;
        this.writer = writer;
        this.stock = stock;
        this.decisions = decisions;
        this.publisher = publisher.orElse(null);
        this.protectSellout = protectSellout;
        confirmed = metrics.counter("vf.claim.inbox.sellout.confirmed");
        this.transaction = new TransactionTemplate(template.getTransactionManager());
        transaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        transaction.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
    }

    int process(long campaignId, int limit) {
        if (limit < 1 || limit > ClaimDecisions.MAX_UNIT_POOL_BATCH) {
            throw new IllegalArgumentException("SQL claim worker batch size must be 1..32");
        }
        var outcome = transaction.execute(status -> issue(campaignId, limit));
        if (outcome.confirmSellout()) {
            // 不在同一事务内升级活动锁，避免并发 Worker 互等。
            outcome = transaction.execute(status -> confirmSellout(campaignId, limit));
            if (outcome.marked()) confirmed.increment();
        }
        if (publisher == null) decisions.publishCommittedBatch(ClaimDispatch.SQL_INBOX, outcome.completed());
        else if (!outcome.completed().isEmpty()) publisher.committed(outcome.completed());
        return outcome.completed().size();
    }

    private Outcome issue(long campaignId, int limit) {
        var row = publisher == null ? campaigns.shareById(campaignId) : inbox.shareDueCampaign(campaignId);
        if (publisher != null && row.isEmpty()) return IDLE;
        var campaign = requireInboxRoute(row.orElseThrow());
        var batch = inbox.lockDue(campaignId, limit);
        if (batch.isEmpty()) return IDLE;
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
        finish(campaignId, batch.subList(0, issued));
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
        // 与准入、分配和补货持有的活动共享锁互斥。库存单元和未生成配额均已在本事务复核。
        boolean mark = protectSellout && !inbox.soldOut(campaignId);
        if (mark) requireRows(inbox.confirmSellout(campaignId), 1);
        var rejected = reject(campaignId, batch, commands(campaignId, batch), ErrorCode.OUT_OF_STOCK);
        return new Outcome(rejected.completed(), false, mark);
    }

    private Outcome reject(long campaignId, List<Pending> batch, List<ClaimCommand> commands, ErrorCode failure) {
        writer.writeInboxRejections(campaignId, commands, failure);
        finish(campaignId, batch);
        return new Outcome(commands, false);
    }

    private void finish(long campaignId, List<Pending> batch) {
        if (publisher != null) {
            // 活动内每个 PENDING 行独占一个席位。两张表各更新 N 行才允许整批提交。
            requireRows(inbox.finishAndRelease(campaignId, batch), batch.size() * 2);
            return;
        }
        requireRows(inbox.finish(campaignId, batch), batch.size());
        requireRows(inbox.release(campaignId, batch), batch.size());
    }

    private void defer(long campaignId, List<Pending> batch) {
        requireRows(inbox.retryLater(campaignId, batch), batch.size());
    }

    private static CampaignRow requireInboxRoute(CampaignRow campaign) {
        if (campaign.getClaimDispatch() != ClaimDispatch.SQL_INBOX || campaign.getClaimMode() != ClaimMode.QUEUED
                || campaign.getFulfillmentMode() != FulfillmentMode.LOCAL
                || campaign.getClaimEngineVersion() != CampaignRow.UNIT_POOL_ENGINE) {
            throw new IllegalStateException("Claim dispatch does not match the SQL inbox worker");
        }
        return campaign;
    }

    private static List<ClaimCommand> commands(long campaignId, List<Pending> batch) {
        return batch.stream().map(pending -> {
            var command = new ClaimCommand(campaignId, pending.userId(), pending.acceptedAt(), ClaimCommand.UNIT_POOL);
            if (!command.claimId().toString().equals(pending.claimId())) {
                throw new IllegalStateException("SQL inbox claim identity mismatch");
            }
            return command;
        }).toList();
    }

    private static void requireRows(int actual, int expected) {
        if (actual != expected) throw new IllegalStateException("SQL inbox batch state changed while locked");
    }
}
