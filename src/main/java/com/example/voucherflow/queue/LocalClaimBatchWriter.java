package com.example.voucherflow.queue;

import com.example.voucherflow.campaign.mapper.CampaignMapper;
import com.example.voucherflow.campaign.model.CampaignRow;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.inventory.InventoryService;
import com.example.voucherflow.inventory.StockUnitPool;
import com.example.voucherflow.issuance.LocalIssueWriter;
import com.example.voucherflow.queue.mapper.LocalClaimBatchMapper;
import com.example.voucherflow.queue.mapper.LocalClaimBatchMapper.Allocation;
import com.example.voucherflow.queue.mapper.LocalClaimBatchMapper.Issued;
import com.example.voucherflow.queue.mapper.LocalClaimBatchMapper.Key;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Collectors;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Component;

/** 在调用方事务内处理新领取；返回 false 时调用方必须回滚整批。 */
@Component
final class LocalClaimBatchWriter {
    private final CampaignMapper campaigns;
    private final InventoryService inventory;
    private final LocalClaimBatchMapper batch;
    private final LocalIssueWriter localIssues;
    private final StockUnitPool stockUnits;
    private final org.springframework.util.ConcurrentLruCache<Long, Integer> bucketCounts;

    LocalClaimBatchWriter(
            CampaignMapper campaigns,
            InventoryService inventory,
            LocalClaimBatchMapper batch,
            LocalIssueWriter localIssues,
            StockUnitPool stockUnits) {
        this.campaigns = campaigns;
        this.inventory = inventory;
        this.batch = batch;
        this.localIssues = localIssues;
        this.stockUnits = stockUnits;
        // 发布后的分桶数固定。缓存仅用于调度，扣库存仍在事务内核对真实活动。
        bucketCounts =
                new org.springframework.util.ConcurrentLruCache<>(
                        1024, id -> campaigns.localQueueBucketCount(id).orElse(0));
    }

    int routingBucket(ClaimCommand command) {
        int count = bucketCounts.get(command.campaignId());
        return count == 0 ? -1 : Math.floorMod(command.userId(), count);
    }

    boolean write(long campaignId, List<ClaimCommand> commands) {
        // 与逐笔路径采用相同的加锁次序：决定行、活动、库存。批内各决定行、各库存桶分别按主键排序。
        var keys = keys(commands);
        int size = keys.size();
        try {
            requireRows(batch.insertClaims(campaignId, keys), size);
        } catch (DuplicateKeyException alreadyDelivered) {
            return false;
        }
        var campaign = campaigns.shareById(campaignId).orElse(null);
        if (campaign == null
                || campaign.getClaimMode() != ClaimMode.QUEUED
                || campaign.getFulfillmentMode() != FulfillmentMode.LOCAL
                || campaign.getClaimDispatch() != ClaimDispatch.BROKER
                || campaign.getClaimEngineVersion() != commands.getFirst().engineVersion()) {
            return false;
        }
        var orders = new ArrayList<Allocation>(size);
        var assignments = new ArrayList<StockUnitPool.Assignment>(size);
        if (campaign.getClaimEngineVersion() == CampaignRow.UNIT_POOL_ENGINE) {
            if (stockUnits.claimFailure(campaign) != null) return false;
            int preferred = InventoryService.preferredBucket(campaign, keys.getFirst().userId());
            var units = stockUnits.tryAcquire(campaign, preferred, size);
            if (units.size() != size) return false;
            allocateUnits(keys, units, orders, assignments);
        } else {
            var quantities = new TreeMap<Integer, Integer>();
            for (var key : keys) {
                int bucket = InventoryService.preferredBucket(campaign, key.userId());
                quantities.merge(bucket, 1, Integer::sum);
                orders.add(new Allocation(key.userId(), bucket, UUID.randomUUID().toString()));
            }
            for (var item : quantities.entrySet()) {
                if (!inventory.tryIssueBucketInCurrentTransaction(
                        campaign, item.getKey(), item.getValue())) {
                    return false;
                }
            }
        }
        return writeOrders(campaign, keys, orders, assignments);
    }

    /** 在调用方持有活动共享锁和待办行锁时，按已锁库存数量办理最早的一段待办。 */
    int writeInboxIssues(CampaignRow campaign, List<ClaimCommand> commands) {
        int preferred = InventoryService.preferredBucket(campaign, commands.getFirst().userId());
        var units = stockUnits.tryAcquire(campaign, preferred, commands.size());
        int count = units.size();
        if (count == 0) return 0;

        var keys = keys(commands.subList(0, count));
        var orders = new ArrayList<Allocation>(count);
        var assignments = new ArrayList<StockUnitPool.Assignment>(count);
        allocateUnits(keys, units, orders, assignments);
        if (localIssues.usesValues()) {
            // 锁住的待办已独占活动和用户，直接写完整决定。任一步失败都回滚库存和发券。
            long id = campaign.getId();
            requireRows(batch.insertOrders(campaign, orders), count);
            stockUnits.consume(campaign, assignments);
            var claims = keys.stream().collect(Collectors.toMap(Key::userId, Key::claimId));
            var issued = localIssues.issueInbox(campaign, keys.stream().map(Key::userId).toList());
            var decisions =
                    issued.stream()
                            .map(o -> new Issued(claims.get(o.userId()), o.userId(), o.id()))
                            .toList();
            requireRows(batch.insertDecisions(id, decisions), count);
            return count;
        }
        requireRows(batch.insertClaims(campaign.getId(), keys), count);
        if (!writeOrders(campaign, keys, orders, assignments)) {
            throw new IllegalStateException("SQL claim already has an order before completion");
        }
        return count;
    }

    void writeInboxRejections(long campaignId, List<ClaimCommand> commands, ErrorCode reason) {
        requireRows(
                batch.insertRejections(campaignId, keys(commands), reason.name()), commands.size());
    }

    private static List<Key> keys(List<ClaimCommand> commands) {
        return commands.stream()
                .sorted(Comparator.comparingLong(ClaimCommand::userId))
                .map(c -> new Key(c.userId(), c.claimId().toString()))
                .toList();
    }

    private static void allocateUnits(
            List<Key> keys,
            List<StockUnitPool.Unit> units,
            List<Allocation> orders,
            List<StockUnitPool.Assignment> assignments) {
        for (int i = 0; i < keys.size(); i++) {
            long user = keys.get(i).userId();
            var unit = units.get(i);
            orders.add(new Allocation(user, unit.bucketNo(), UUID.randomUUID().toString()));
            assignments.add(new StockUnitPool.Assignment(unit, user));
        }
    }

    private boolean writeOrders(
            CampaignRow campaign,
            List<Key> keys,
            List<Allocation> orders,
            List<StockUnitPool.Assignment> assignments) {
        long campaignId = campaign.getId();
        int size = keys.size();
        try {
            requireRows(batch.insertOrders(campaign, orders), size);
        } catch (DuplicateKeyException ex) {
            // 兼容其他入口已经为该活动用户建单的情况；独立的请求号冲突仍按技术错误处理。
            if (batch.anyExistingOrder(campaignId, keys)) return false;
            throw ex;
        }
        if (!assignments.isEmpty()) stockUnits.consume(campaign, assignments);
        requireRows(batch.linkDecisions(campaignId, keys), size);
        localIssues.issue(campaign, keys.stream().map(Key::userId).toList());
        return true;
    }

    private static void requireRows(int actual, int expected) {
        if (actual != expected) {
            throw new IllegalStateException(
                    "Expected " + expected + " local claim rows, wrote " + actual);
        }
    }
}
