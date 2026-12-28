package com.example.voucherflow.inventory;

import com.example.voucherflow.campaign.mapper.CampaignMapper;
import com.example.voucherflow.campaign.model.CampaignRow;
import com.example.voucherflow.campaign.model.CampaignStatus;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.inventory.mapper.StockUnitMapper;
import com.example.voucherflow.inventory.mapper.StockUnitMapper.Bucket;
import com.example.voucherflow.queue.ClaimQueueProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

/** 发布与补货建立可分配单元，领取事务将单元绑定到对应订单。 */
@Service
public class StockUnitPool {
    private static final Logger log = LoggerFactory.getLogger(StockUnitPool.class);
    private static final int MAX_REFILL_CANDIDATES = 64;

    public record Unit(int bucketNo, int unitNo) {}

    public record Assignment(Unit unit, long userId) {}

    private final StockUnitMapper units;
    private final CampaignMapper campaigns;
    private final TransactionTemplate tx;
    private final TransactionTemplate refillTx;
    private final AtomicBoolean scanning = new AtomicBoolean();
    private final ClaimQueueProperties messaging;
    private final boolean unitPoolWorker;
    private final boolean inboxWorker;
    private final Clock clock;
    private final int lowWater;
    private final int target;
    private final Counter poolShortages;
    private final Counter refilledUnits;
    private final Timer refillTime;

    public StockUnitPool(
            StockUnitMapper units,
            CampaignMapper campaigns,
            TransactionTemplate tx,
            ClaimQueueProperties messaging,
            Clock clock,
            MeterRegistry metrics,
            @Value("${voucherflow.messaging.worker-engine:COUNTER}") String workerEngine,
            @Value("${voucherflow.messaging.inbox-worker-enabled:false}") boolean inboxWorker,
            @Value("${voucherflow.messaging.integrated-claim-flow:false}") boolean integrated,
            @Value("${voucherflow.inventory.unit-pool-low-water:48}") int lowWater,
            @Value("${voucherflow.inventory.unit-pool-target:96}") int target) {
        if (lowWater < 1 || target <= lowWater || target > 512) {
            throw new IllegalArgumentException(
                    "Stock unit pool requires 1 <= low water < target <= 512");
        }
        this.units = units;
        this.campaigns = campaigns;
        this.tx = tx;
        this.messaging = messaging;
        this.unitPoolWorker = "UNIT_POOL".equalsIgnoreCase(workerEngine);
        this.inboxWorker = inboxWorker;
        this.refillTx =
                inboxWorker && integrated
                        ? new TransactionTemplate(tx.getTransactionManager())
                        : null;
        if (refillTx != null)
            refillTx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.clock = clock;
        this.lowWater = lowWater;
        this.target = target;
        poolShortages = metrics.counter("vf.stock.unit.pool.shortages");
        refilledUnits = metrics.counter("vf.stock.unit.replenished");
        refillTime = metrics.timer("vf.stock.unit.replenishment.time");
    }

    /** 发布方持有活动排他锁，初始水位与 ACTIVE 状态一并提交。 */
    @Transactional(propagation = Propagation.MANDATORY)
    public void initialize(CampaignRow campaign) {
        requirePool(campaign);
        long campaignId = campaign.getId();
        int bucketCount = Math.min(campaign.getTotalStock(), campaign.getStockBucketCount());
        requireRows(units.initializeQuotas(campaignId), bucketCount);
        for (int bucketNo = 0; bucketNo < bucketCount; bucketNo++) {
            var bucket = new Bucket(campaignId, bucketNo);
            if (refillLocked(bucket, UUID.randomUUID()) == 0) {
                throw new IllegalStateException("Could not prepare stock units for publication");
            }
        }
    }

    /** 调用方持有活动共享锁。返回不足整批时，调用方结束事务后再重试。 */
    @Transactional(propagation = Propagation.MANDATORY)
    public List<Unit> tryAcquire(CampaignRow campaign, int preferredBucket, int count) {
        requirePool(campaign);
        long campaignId = campaign.getId();
        var preferred = units.lockAvailable(campaignId, preferredBucket, count, false);
        if (preferred.size() == count) {
            return preferred;
        }
        var acquired = new ArrayList<>(preferred);
        acquired.addAll(
                units.lockAvailable(campaignId, preferredBucket, count - preferred.size(), true));
        if (acquired.size() < count) {
            poolShortages.increment();
        }
        return acquired;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void consume(CampaignRow campaign, List<Assignment> assignments) {
        requirePool(campaign);
        requireRows(units.consume(campaign.getId(), assignments), assignments.size());
    }

    /** 普通分配事务结束后，用新事务取得活动排他锁，再复核可用单元和未生成配额。 */
    @Transactional(propagation = Propagation.MANDATORY)
    public Optional<CampaignRow> lockForSellout(long campaignId) {
        return campaigns
                .lockById(campaignId)
                .filter(row -> row.getClaimEngineVersion() == CampaignRow.UNIT_POOL_ENGINE);
    }

    public boolean hasRemaining(long campaignId) {
        return units.hasRemaining(campaignId);
    }

    public ErrorCode claimFailure(CampaignRow campaign) {
        if (campaign.getStatus() == CampaignStatus.DRAFT) return ErrorCode.NOT_FOUND;
        if (campaign.getStatus() == CampaignStatus.DISABLED) return ErrorCode.CAMPAIGN_DISABLED;
        var now = clock.instant();
        if (campaign.getStatus() == CampaignStatus.ENDED || !now.isBefore(campaign.getEndAt())) {
            return ErrorCode.CAMPAIGN_ENDED;
        }
        return now.isBefore(campaign.getStartAt()) ? ErrorCode.CAMPAIGN_NOT_STARTED : null;
    }

    @Scheduled(fixedDelayString = "${voucherflow.inventory.unit-pool-refill-ms:250}")
    public void refillLowBuckets() {
        boolean broker = messaging.enabled() && messaging.consumerEnabled() && unitPoolWorker;
        if (!broker && !inboxWorker) return;
        if (refillTx != null) {
            // 启动检查与定时扫描可能并发。跨实例竞争由逐桶 SKIP LOCKED 和锁内水位复核处理。
            if (!scanning.compareAndSet(false, true)) return;
            try {
                refillGrouped(
                        units.refillCandidates(lowWater, MAX_REFILL_CANDIDATES, broker, true));
            } finally {
                scanning.set(false);
            }
            return;
        }
        for (var bucket :
                units.refillCandidates(lowWater, MAX_REFILL_CANDIDATES, broker, inboxWorker)) {
            try {
                replenish(bucket.campaignId(), bucket.bucketNo(), UUID.randomUUID());
            } catch (TransientDataAccessException contention) {
                log.debug(
                        "Will retry replenishing campaign {} bucket {}",
                        bucket.campaignId(),
                        bucket.bucketNo(),
                        contention);
            }
        }
    }

    /** 候选已按活动和桶排序。合并同活动的低水位请求，限制单次持锁范围。 */
    private void refillGrouped(List<Bucket> candidates) {
        for (int start = 0; start < candidates.size(); ) {
            long campaignId = candidates.get(start).campaignId();
            int end = start + 1;
            while (end < candidates.size()
                    && end - start < 4
                    && candidates.get(end).campaignId() == campaignId) end++;
            var group = candidates.subList(start, end);
            try {
                int created =
                        refillTime.record(
                                (Supplier<Integer>)
                                        () ->
                                                refillTx.execute(
                                                        status -> {
                                                            if (!canReplenish(campaignId)) return 0;
                                                            int count = 0;
                                                            for (var bucket : group)
                                                                count +=
                                                                        refillLocked(
                                                                                bucket,
                                                                                UUID.randomUUID());
                                                            return count;
                                                        }));
                refilledUnits.increment(created);
            } catch (TransientDataAccessException contention) {
                log.debug("Will retry low stock buckets for campaign {}", campaignId, contention);
            }
            start = end;
        }
    }

    private boolean canReplenish(long campaignId) {
        var campaign = campaigns.shareById(campaignId).orElse(null);
        return campaign != null
                && campaign.getClaimEngineVersion() == CampaignRow.UNIT_POOL_ENGINE
                && campaign.getStatus() == CampaignStatus.ACTIVE
                && clock.instant().isBefore(campaign.getEndAt());
    }

    /** 同批次标识可安全重放；任何失败都会回滚配额、批次记录和单元插入。 */
    public int replenish(long campaignId, int bucketNo, UUID batchId) {
        Supplier<Integer> refill =
                () ->
                        tx.execute(
                                status -> {
                                    if (!canReplenish(campaignId)) return 0;
                                    return refillLocked(new Bucket(campaignId, bucketNo), batchId);
                                });
        int created = refillTime.record(refill);
        refilledUnits.increment(created);
        return created;
    }

    private int refillLocked(Bucket bucket, UUID batchId) {
        var quota = units.lockQuota(bucket).orElse(null);
        if (quota == null
                || quota.remainingQuota() == 0
                || units.batchExists(bucket, batchId.toString())) return 0;
        int available = units.availableUnits(bucket);
        if (available >= lowWater) return 0;
        int count = Math.min(target - available, quota.remainingQuota());
        requireRows(units.advanceQuota(bucket, count), 1);
        requireRows(units.insertBatch(bucket, batchId.toString(), quota.nextUnitNo(), count), 1);
        requireRows(units.insertUnits(bucket, quota.nextUnitNo(), count), count);
        return count;
    }

    private static void requirePool(CampaignRow campaign) {
        if (campaign.getClaimEngineVersion() != CampaignRow.UNIT_POOL_ENGINE) {
            throw new IllegalArgumentException("Campaign does not use the stock unit pool");
        }
    }

    private static void requireRows(int actual, int expected) {
        if (actual != expected) {
            throw new IllegalStateException(
                    "Expected " + expected + " stock unit rows, wrote " + actual);
        }
    }
}
