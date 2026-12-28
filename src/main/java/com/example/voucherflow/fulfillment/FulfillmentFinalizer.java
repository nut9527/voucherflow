package com.example.voucherflow.fulfillment;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.inventory.InventoryService;
import com.example.voucherflow.issuance.mapper.OrderMapper;
import com.example.voucherflow.issuance.model.FulfillmentStatus;
import com.example.voucherflow.issuance.model.OrderRow;
import com.example.voucherflow.notification.NotificationService;
import com.example.voucherflow.redemption.mapper.VoucherMapper;
import com.example.voucherflow.redemption.model.VoucherRow;
import java.util.Objects;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** 在同一事务中确认履约终态、库存流水、券和站内通知。 */
@Service
public class FulfillmentFinalizer {
    public record SupplierTerminal(long orderId, long revision) {}

    private final OrderMapper orders;
    private final InventoryService inventory;
    private final VoucherMapper vouchers;
    private final NotificationService notifications;
    private final SupplierStore supplier;
    private final SupplierReceiptStore receipts;
    private final ApplicationEventPublisher events;

    public FulfillmentFinalizer(
            OrderMapper orders,
            InventoryService inventory,
            VoucherMapper vouchers,
            NotificationService notifications,
            SupplierStore supplier,
            SupplierReceiptStore receipts,
            ApplicationEventPublisher events) {
        this.orders = orders;
        this.inventory = inventory;
        this.vouchers = vouchers;
        this.notifications = notifications;
        this.supplier = supplier;
        this.receipts = receipts;
        this.events = events;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public FinalizationResult issueLocalVoucherInCurrentTransaction(OrderRow order) {
        var voucher = issueVoucher(order, null);
        return new FinalizationResult(
                order.getId(), FulfillmentStatus.FULFILLED, voucher.getId(), false);
    }

    /** 修复命令在自身事务中应用专属查询证据，并核对请求携带的订单版本。 */
    @Transactional(propagation = Propagation.MANDATORY)
    public EvidenceApplyResult applyReceiptInCurrentTransaction(
            long orderId, long receiptId, String commandId, long expectedRevision) {
        return apply(orderId, receiptId, commandId, expectedRevision);
    }

    /** 为执行器和回执补偿提供带事务的终态确认入口。 */
    @Transactional
    public EvidenceApplyResult applyReceipt(long receiptId) {
        var receipt = receipts.find(receiptId);
        return apply(receipt.orderId(), receiptId, null, null);
    }

    private EvidenceApplyResult apply(
            long orderId, long receiptId, String commandId, Long expectedRevision) {
        var order = supplier.lock(orderId);
        var receipt = receipts.lock(receiptId);
        if (receipt.orderId() != orderId) {
            throw new IllegalArgumentException("Receipt belongs to another order");
        }
        // 远程取证期间订单可能已被回调或执行器推进，持锁后再比较版本才能识别过时的修复请求。
        if (expectedRevision != null && expectedRevision != order.revision()) {
            throw new BusinessException(ErrorCode.REVISION_CONFLICT);
        }
        if ("APPLIED".equals(receipt.applyState()) || "IGNORED".equals(receipt.applyState())) {
            return new EvidenceApplyResult("REPLAY", order.revision());
        }
        if (commandId == null && "HELD_FOR_COMMAND".equals(receipt.applyState())) {
            throw new IllegalArgumentException("Repair evidence requires a command");
        }
        if (commandId != null
                && (!"REPAIR_QUERY".equals(receipt.source())
                        || !"HELD_FOR_COMMAND".equals(receipt.applyState()))) {
            throw new IllegalArgumentException("Command requires held query evidence");
        }
        SupplierEvidenceService.validateAssociation(order, receipt.result());
        return switch (assess(order, receipt)) {
            case APPLY -> applyAccepted(order, receipt, commandId);
            case STALE_EXECUTOR -> recordVerdict(order, receipt, "STALE", "STALE_EXECUTOR");
            case IGNORED_OLD_VERSION ->
                    recordVerdict(order, receipt, "IGNORED", "IGNORED_OLD_VERSION");
            case CONFLICT -> recordVerdict(order, receipt, "CONFLICT", "CONFLICT");
            case REPLAY -> recordVerdict(order, receipt, "APPLIED", "REPLAY");
        };
    }

    private enum Verdict {
        APPLY,
        STALE_EXECUTOR,
        IGNORED_OLD_VERSION,
        CONFLICT,
        REPLAY
    }

    /** 依次判断执行租约、供应商结果版本和本地终态是否允许接受当前回执。 */
    private Verdict assess(SupplierStore.Order order, SupplierReceiptStore.Receipt receipt) {
        // 执行器回执只代表某次租约下的结果；租约已被接管时保留证据，但不允许旧执行器推进订单。
        if ("WORKER".equals(receipt.source())
                && (!"RUNNING".equals(order.jobState())
                        || !Objects.equals(receipt.token(), order.token())
                        || !supplier.now().isBefore(order.leaseUntil()))) {
            return Verdict.STALE_EXECUTOR;
        }
        var result = receipt.result();
        if (order.lastVersion() != null && result.resultVersion() != null) {
            var previous = receipts.find(order.lastReceipt()).result();
            // 终态内容冲突优先于版本先后判定，旧版本也可能揭示相互矛盾的发放结果。
            if (previous.terminal()
                    && result.terminal()
                    && (!previous.status().equals(result.status())
                            || !Objects.equals(previous.voucherRef(), result.voucherRef()))) {
                return Verdict.CONFLICT;
            }
            if (result.resultVersion() < order.lastVersion()) {
                return Verdict.IGNORED_OLD_VERSION;
            }
            // 同一供应商版本只能对应同一结果，已接受的终态也不能被后续不同结果替换。
            if ((result.resultVersion().equals(order.lastVersion()) && !previous.equals(result))
                    || (previous.terminal() && !previous.equals(result))) {
                return Verdict.CONFLICT;
            }
        }
        // 已完成订单只接受与本地终态一致的重放，避免再次确认或释放库存。
        if (order.terminal()) {
            boolean matches =
                    "FULFILLED".equals(order.status()) && "SUCCEEDED".equals(result.status())
                            || "FAILED".equals(order.status())
                                    && "REJECTED".equals(result.status());
            return matches ? Verdict.REPLAY : Verdict.CONFLICT;
        }
        return Verdict.APPLY;
    }

    private EvidenceApplyResult recordVerdict(
            SupplierStore.Order order,
            SupplierReceiptStore.Receipt receipt,
            String state,
            String disposition) {
        receipts.setState(receipt.id(), state);
        return new EvidenceApplyResult(disposition, order.revision());
    }

    private EvidenceApplyResult applyAccepted(
            SupplierStore.Order order, SupplierReceiptStore.Receipt receipt, String commandId) {
        var result = receipt.result();
        if (result.resultVersion() != null) {
            supplier.acceptVersion(order.id(), receipt.id(), result.resultVersion());
        }
        // 供应商仍可能完成发放，收到处理中或查无记录的回执时保留预留库存。
        if (!result.terminal()) {
            receipts.setState(receipt.id(), "APPLIED");
            return new EvidenceApplyResult("PROGRESS", supplier.find(order.id()).revision());
        }
        var row = orders.lockById(order.id()).orElseThrow();
        if ("SUCCEEDED".equals(result.status())) {
            inventory.confirmInCurrentTransaction(row.getCampaignId(), row.getId());
            if (orders.markFulfilled(row.getId()) != 1) {
                throw new IllegalStateException("Order confirmation failed");
            }
            issueVoucher(row, result.voucherRef());
            supplier.markLateFulfillment(order.id());
        } else {
            inventory.releaseInCurrentTransaction(order.campaignId(), order.id());
            supplier.markFailed(order.id());
            notifications.record(row.getUserId(), row.getId(), null);
        }
        supplier.completeWithReceipt(order.id(), receipt.id(), commandId);
        receipts.setState(receipt.id(), "APPLIED");
        long revision = supplier.find(order.id()).revision();
        events.publishEvent(new SupplierTerminal(order.id(), revision));
        return new EvidenceApplyResult("APPLIED", revision);
    }

    private VoucherRow issueVoucher(OrderRow order, String supplierVoucherRef) {
        var voucher = new VoucherRow();
        voucher.setOrderId(order.getId());
        voucher.setCampaignId(order.getCampaignId());
        voucher.setUserId(order.getUserId());
        voucher.setExpiresAt(order.getExpiresAt());
        voucher.setSupplierVoucherRef(supplierVoucherRef);
        vouchers.insert(voucher);
        notifications.record(order.getUserId(), order.getId(), voucher.getId());
        return voucher;
    }
}
