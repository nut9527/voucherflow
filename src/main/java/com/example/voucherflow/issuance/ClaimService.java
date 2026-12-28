package com.example.voucherflow.issuance;

import com.example.voucherflow.campaign.mapper.CampaignMapper;
import com.example.voucherflow.campaign.model.CampaignRow;
import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.fulfillment.FulfillmentProperties;
import com.example.voucherflow.fulfillment.SupplierStore;
import com.example.voucherflow.fulfillment.supplier.SupplierProtocol;
import com.example.voucherflow.identity.CurrentUser;
import com.example.voucherflow.infrastructure.DirectClaimTiming;
import com.example.voucherflow.inventory.InventoryService;
import com.example.voucherflow.inventory.ReservationNotAcquiredException;
import com.example.voucherflow.inventory.StockUnitPool;
import com.example.voucherflow.issuance.mapper.OrderMapper;
import com.example.voucherflow.issuance.model.FulfillmentStatus;
import com.example.voucherflow.issuance.model.OrderRow;
import com.example.voucherflow.issuance.model.OrderView;
import com.example.voucherflow.protection.BoundedSingleFlight;
import com.example.voucherflow.protection.DirectClaimConcurrency;
import java.util.Optional;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.TransactionTemplate;

/** 同一用户重复领取同一活动时返回原单。本地券在领取事务中签发，供应商订单先预留库存。 */
@Service
public class ClaimService {
    private record ClaimKey(long campaignId, long userId) {}

    private final CurrentUser currentUser;
    private final CampaignMapper campaigns;
    private final OrderMapper orders;
    private final InventoryService inventory;
    private final LocalIssueWriter localIssues;
    private final TransactionTemplate tx;
    private final FulfillmentProperties fulfillment;
    private final SupplierStore supplier;
    private final DirectClaimConcurrency directConcurrency;
    private final BoundedSingleFlight<ClaimKey, Optional<OrderView>> orderRecovery;
    private final BoundedSingleFlight<Long, ErrorCode> inventoryRecovery;
    private final StockUnitPool stockUnits;

    public ClaimService(
            CurrentUser currentUser,
            CampaignMapper campaigns,
            OrderMapper orders,
            InventoryService inventory,
            LocalIssueWriter localIssues,
            TransactionTemplate tx,
            FulfillmentProperties fulfillment,
            SupplierStore supplier,
            DirectClaimConcurrency directConcurrency,
            StockUnitPool stockUnits) {
        this.currentUser = currentUser;
        this.campaigns = campaigns;
        this.orders = orders;
        this.inventory = inventory;
        this.localIssues = localIssues;
        this.tx = tx;
        this.fulfillment = fulfillment;
        this.supplier = supplier;
        this.directConcurrency = directConcurrency;
        this.orderRecovery = directConcurrency.recoveryGate();
        this.inventoryRecovery = directConcurrency.recoveryGate();
        this.stockUnits = stockUnits;
    }

    /** 在同一事务中复用已有领取结果或创建新订单。 */
    public FulfillmentDtos.ClaimResult claim(long campaignId) {
        long userId = currentUser.requireUserId();
        if (directConcurrency.transactionScoped()) return claimDirect(campaignId, userId);
        return directConcurrency.execute(() -> claimDirect(campaignId, userId));
    }

    private FulfillmentDtos.ClaimResult claimDirect(long campaignId, long userId) {
        for (int attempt = 0; attempt < 2; attempt++) {
            try {
                // 单次写事务结束（包括提交或回滚）即归还许可，下一次写入重新申请。
                if (directConcurrency.transactionScoped()) {
                    return directConcurrency.execute(() -> directTransaction(campaignId, userId));
                }
                return directTransaction(campaignId, userId);
            } catch (ReservationNotAcquiredException ex) {
                break;
            } catch (DataAccessResourceFailureException | TransactionSystemException ex) {
                // 连接或提交失败时事务可能已经落库，先回查而不直接判为领取失败。
                return replayUnknown(campaignId, userId);
            } catch (DuplicateKeyException ex) {
                // 唯一约束覆盖并发重复领取，冲突请求复用已提交订单。
                return recoverOrder(campaignId, userId).map(this::replay).orElseThrow(() -> ex);
            } catch (PessimisticLockingFailureException ex) {
                // 第一次锁冲突后另开事务；两次均冲突时回查订单和已提交库存。
            }
        }
        return recoverOrder(campaignId, userId)
                .map(this::replay)
                .orElseThrow(
                        () ->
                                new BusinessException(
                                        directConcurrency.transactionScoped()
                                                ? inventoryRecovery.load(
                                                        campaignId,
                                                        () ->
                                                                inventory.reservationFailure(
                                                                        campaignId))
                                                : inventory.reservationFailure(campaignId)));
    }

    private Optional<OrderView> recoverOrder(long campaignId, long userId) {
        if (!directConcurrency.transactionScoped())
            return orders.findByCampaignAndUser(campaignId, userId);
        return orderRecovery.load(
                new ClaimKey(campaignId, userId),
                () -> orders.findByCampaignAndUser(campaignId, userId));
    }

    private FulfillmentDtos.ClaimResult directTransaction(long campaignId, long userId) {
        var timing = DirectClaimTiming.current();
        long start = timing == null ? 0 : System.nanoTime();
        try {
            return tx.execute(
                    status -> {
                        var lookup =
                                campaigns
                                        .shareForDirectClaim(campaignId, userId)
                                        .orElseThrow(
                                                () -> new BusinessException(ErrorCode.NOT_FOUND));
                        return issueOrReplay(lookup.campaign(), userId, lookup.orderExists());
                    });
        } finally {
            if (timing != null) timing.transaction(System.nanoTime() - start);
        }
    }

    public FulfillmentDtos.ClaimResult createForUserInCurrentTransaction(
            long campaignId, long userId) {
        // 管理端停用需取得活动独占锁，同一活动的领取共享活动状态。
        var campaign =
                campaigns
                        .shareById(campaignId)
                        .orElseThrow(() -> new BusinessException(ErrorCode.NOT_FOUND));
        return issueOrReplay(campaign, userId, true);
    }

    private FulfillmentDtos.ClaimResult issueOrReplay(
            CampaignRow campaign, long userId, boolean checkOrder) {
        long campaignId = campaign.getId();
        if (campaign.getClaimDispatch() == ClaimDispatch.SQL_INBOX) {
            throw new IllegalStateException("Campaign requires the SQL inbox claim worker");
        }
        // 直领只在探测到旧单时加载完整回执。并发新单仍由唯一键和事务外回查兜底。
        if (checkOrder) {
            var existing = orders.findByCampaignAndUser(campaignId, userId);
            if (existing.isPresent()) return replay(existing.get());
        }
        if (campaign.getClaimEngineVersion() == CampaignRow.UNIT_POOL_ENGINE) {
            throw new IllegalStateException(
                    "Unit pool campaign requires the unit pool claim worker");
        }
        if (campaign.getFulfillmentMode() == FulfillmentMode.SUPPLIER
                && (!fulfillment.isEnabled()
                        || !fulfillment.isAcceptingNew()
                        || !fulfillment.getSupplierId().equals(campaign.getSupplierId())
                        || !fulfillment
                                .getContractVersion()
                                .equals(campaign.getContractVersion()))) {
            throw new BusinessException(ErrorCode.SYSTEM_BUSY);
        }
        boolean local = campaign.getFulfillmentMode() == FulfillmentMode.LOCAL;
        int bucket =
                local
                        ? inventory.issueLocalInCurrentTransaction(campaign, userId)
                        : inventory.reserveInCurrentTransaction(campaign);
        var order = new OrderRow();
        order.setStockBucket(bucket);
        order.setRequestNo(UUID.randomUUID().toString());
        order.setCampaignId(campaignId);
        order.setUserId(userId);
        order.setFulfillmentMode(campaign.getFulfillmentMode());
        order.setExpiresAt(campaign.getRedeemEndAt());
        if (campaign.getFulfillmentMode() == FulfillmentMode.SUPPLIER) {
            order.setSupplierId(campaign.getSupplierId());
            order.setProductCode(campaign.getProductCode());
            order.setContractVersion(campaign.getContractVersion());
            order.setSubjectRef("user:" + userId);
            order.setRequestFingerprint(
                    SupplierProtocol.fingerprint(order.getProductCode(), order.getSubjectRef()));
            // 本地截止时间预留十秒余量，减少贴近供应商幂等窗口边界时重发的风险。
            order.setIdempotencyDeadlineAt(
                    supplier.now().plusSeconds(fulfillment.getIdempotencySeconds() - 10));
        }
        orders.insert(order);
        if (!local) {
            inventory.appendReserveInCurrentTransaction(campaignId, order.getId());
            return new FulfillmentDtos.ClaimResult(
                    order.getId().toString(),
                    Long.toString(campaignId),
                    FulfillmentStatus.PENDING,
                    null,
                    false);
        }
        long voucherId = localIssues.issueOrder(campaign, order);
        return new FulfillmentDtos.ClaimResult(
                order.getId().toString(),
                Long.toString(campaignId),
                FulfillmentStatus.FULFILLED,
                Long.toString(voucherId),
                false);
    }

    /** 调用方已锁定领取决定和活动，并从库存池锁定本次分配的单元。 */
    public FulfillmentDtos.ClaimResult issueUnitInCurrentTransaction(
            CampaignRow campaign, long userId, StockUnitPool.Unit unit) {
        var order = new OrderRow();
        order.setStockBucket(unit.bucketNo());
        order.setRequestNo(UUID.randomUUID().toString());
        order.setCampaignId(campaign.getId());
        order.setUserId(userId);
        order.setFulfillmentMode(FulfillmentMode.LOCAL);
        order.setExpiresAt(campaign.getRedeemEndAt());
        orders.insert(order);
        stockUnits.consume(campaign, java.util.List.of(new StockUnitPool.Assignment(unit, userId)));
        long voucherId = localIssues.issueOrder(campaign, order);
        return new FulfillmentDtos.ClaimResult(
                order.getId().toString(),
                campaign.getId().toString(),
                FulfillmentStatus.FULFILLED,
                Long.toString(voucherId),
                false);
    }

    private FulfillmentDtos.ClaimResult replay(OrderView row) {
        return new FulfillmentDtos.ClaimResult(
                Long.toString(row.orderId()),
                Long.toString(row.campaignId()),
                row.status(),
                row.voucherId() == null ? null : row.voucherId().toString(),
                true);
    }

    private FulfillmentDtos.ClaimResult replayUnknown(long campaignId, long userId) {
        Optional<OrderView> order;
        try {
            order = recoverOrder(campaignId, userId);
        } catch (DataAccessException | BusinessException ex) {
            // A saturated recovery gate cannot establish whether the write committed.
            throw new BusinessException(ErrorCode.RESULT_UNKNOWN);
        }
        return order.map(this::replay)
                .orElseThrow(() -> new BusinessException(ErrorCode.RESULT_UNKNOWN));
    }
}
