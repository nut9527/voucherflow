package com.example.voucherflow.inventory;

import com.example.voucherflow.campaign.model.CampaignRow;
import com.example.voucherflow.campaign.model.CampaignStatus;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.fulfillment.FulfillmentProperties;
import com.example.voucherflow.inventory.mapper.InventoryMapper;
import com.example.voucherflow.inventory.mapper.LedgerMapper;
import com.example.voucherflow.inventory.model.LedgerType;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** 在调用方事务中变更库存并记录流水，使库存变动与订单结果共同提交。 */
@Service
@Transactional(
        propagation = Propagation.MANDATORY,
        noRollbackFor = {BusinessException.class, ReservationNotAcquiredException.class})
public class InventoryService {
    private final InventoryMapper inventory;
    private final LedgerMapper ledger;

    private final FulfillmentProperties limits;

    public InventoryService(
            InventoryMapper inventory, LedgerMapper ledger, FulfillmentProperties limits) {
        this.limits = limits;
        this.inventory = inventory;
        this.ledger = ledger;
    }

    /** 在订单生成前预留库存，取得订单号后再补记对应的流水。 */
    public int reserveInCurrentTransaction(CampaignRow campaign) {
        if (inventory.reserve(campaign, limits.getMaxReservedPerCampaign()) != 1) {
            throw new ReservationNotAcquiredException();
        }
        return 0;
    }

    @Transactional(propagation = Propagation.SUPPORTS, readOnly = true)
    public ErrorCode reservationFailure(long campaignId) {
        var state = inventory.diagnoseAvailability(campaignId).orElse(null);
        if (state == null || state.status() == CampaignStatus.DRAFT) {
            return ErrorCode.NOT_FOUND;
        }
        if (state.status() == CampaignStatus.DISABLED) {
            return ErrorCode.CAMPAIGN_DISABLED;
        }
        if (state.observedAt().isBefore(state.startAt())) {
            return ErrorCode.CAMPAIGN_NOT_STARTED;
        }
        if (state.status() == CampaignStatus.ENDED || !state.observedAt().isBefore(state.endAt())) {
            return ErrorCode.CAMPAIGN_ENDED;
        }
        if (state.reservedStock() >= limits.getMaxReservedPerCampaign()) {
            return ErrorCode.SUPPLIER_CAPACITY;
        }
        return state.availableStock() == 0 ? ErrorCode.OUT_OF_STOCK : ErrorCode.SYSTEM_BUSY;
    }

    public void appendReserveInCurrentTransaction(long campaignId, long orderId) {
        ledger.insert(orderId, campaignId, LedgerType.RESERVE);
    }

    /** 本地券在领取事务内签发，一次更新即可将可用库存转为已发库存。 */
    public int issueLocalInCurrentTransaction(CampaignRow campaign, long userId) {
        int preferred = preferredBucket(campaign, userId);
        if (inventory.issueLocal(campaign, preferred, 1) == 1) {
            return preferred;
        }
        // READ COMMITTED 下每次重新选有余额的桶。只对实际扣减的主键加锁。
        while (true) {
            int remaining =
                    inventory
                            .remainingBucket(campaign)
                            .orElseThrow(ReservationNotAcquiredException::new);
            if (inventory.issueLocal(campaign, remaining, 1) == 1) return remaining;
        }
    }

    public static int preferredBucket(CampaignRow campaign, long userId) {
        return Math.floorMod(
                userId, Math.min(campaign.getStockBucketCount(), campaign.getTotalStock()));
    }

    /** 不足整批时由上层回滚已扣的其他桶，然后逐笔选择剩余库存。 */
    public boolean tryIssueBucketInCurrentTransaction(
            CampaignRow campaign, int bucket, int quantity) {
        if (quantity < 1) throw new IllegalArgumentException("Quantity must be positive");
        return inventory.issueLocal(campaign, bucket, quantity) == 1;
    }

    /** 对账按订单分别核对预留与确认流水，合并库存更新后仍需各记一笔。 */
    public void recordLocalIssueInCurrentTransaction(long campaignId, long orderId) {
        ledger.insertLocalIssue(orderId, campaignId);
    }

    /** 将预留转为已发放，并在当前事务中记录确认流水。 */
    public void confirmInCurrentTransaction(long campaignId, long orderId) {
        requireOne(inventory.confirm(orderId));
        ledger.insert(orderId, campaignId, LedgerType.CONFIRM);
    }

    /** 将预留退回可用库存，并在当前事务中记录释放流水。 */
    public void releaseInCurrentTransaction(long campaignId, long orderId) {
        requireOne(inventory.release(orderId));
        ledger.insert(orderId, campaignId, LedgerType.RELEASE);
    }

    private void requireOne(int rows) {
        if (rows != 1) {
            throw new IllegalStateException("Inventory mutation did not affect one row");
        }
    }
}
