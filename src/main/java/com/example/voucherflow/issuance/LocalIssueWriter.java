package com.example.voucherflow.issuance;

import com.example.voucherflow.campaign.model.CampaignRow;
import com.example.voucherflow.issuance.mapper.LocalIssueMapper;
import com.example.voucherflow.issuance.mapper.LocalIssueMapper.IssuedOrder;
import com.example.voucherflow.issuance.mapper.LocalIssueMapper.IssuedVoucher;
import com.example.voucherflow.issuance.model.OrderRow;
import com.example.voucherflow.notification.NotificationService;
import com.example.voucherflow.redemption.model.VoucherRow;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** 按已插入订单的业务唯一键，完成直领和排队领取的流水、券与通知。 */
@Service
public class LocalIssueWriter {
    private final LocalIssueMapper mapper;
    private final boolean values;
    private final boolean integrated;

    public LocalIssueWriter(
            LocalIssueMapper mapper,
            @Value("${voucherflow.messaging.issue-values:false}") boolean values,
            @Value("${voucherflow.messaging.integrated-claim-flow:false}") boolean integrated) {
        this.mapper = mapper;
        this.values = values;
        this.integrated = integrated;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public long issueOrder(CampaignRow campaign, OrderRow order) {
        if (!values) return issue(campaign, List.of(order.getUserId()));
        return write(
                campaign,
                List.of(new IssuedOrder(order.getId(), order.getUserId(), order.getStockBucket())));
    }

    public boolean usesValues() {
        return values;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public List<IssuedOrder> issueInbox(CampaignRow campaign, List<Long> users) {
        var orders = mapper.issuedOrders(campaign, users);
        checkRows(orders.size(), users.size());
        write(campaign, orders);
        return orders;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public Long issue(CampaignRow campaign, List<Long> users) {
        int size = users.size();
        int rowsPerOrder = campaign.getLocalLedgerVersion() == 2 ? 1 : 2;
        checkRows(mapper.insertLedger(campaign, users), size * rowsPerOrder);
        Long voucherId = null;
        if (size == 1) {
            var voucher = new VoucherRow();
            checkRows(mapper.insertSingleVoucher(campaign, users, voucher), 1);
            voucherId = java.util.Objects.requireNonNull(voucher.getId());
        } else {
            checkRows(mapper.insertVouchers(campaign, users), size);
        }
        checkRows(
                mapper.insertNotifications(campaign, users, NotificationService.ISSUED_CONTENT),
                size);
        return voucherId;
    }

    private Long write(CampaignRow campaign, List<IssuedOrder> orders) {
        int size = orders.size();
        checkRows(
                mapper.writeLedger(campaign, orders),
                size * (campaign.getLocalLedgerVersion() == 2 ? 1 : 2));
        List<IssuedVoucher> vouchers;
        if (size == 1) {
            var voucher = new VoucherRow();
            checkRows(mapper.writeSingleVoucher(campaign, orders, voucher), 1);
            var order = orders.getFirst();
            vouchers = List.of(new IssuedVoucher(voucher.getId(), order.id(), order.userId()));
        } else {
            checkRows(mapper.writeVouchers(campaign, orders), size);
            if (integrated) {
                // 多单只需通知关联真实券号，领取决定仍由 issueInbox 返回的订单生成。
                checkRows(
                        mapper.writeInboxNotifications(
                                campaign, orders, NotificationService.ISSUED_CONTENT),
                        size);
                return null;
            }
            vouchers = mapper.issuedVouchers(orders);
            checkRows(vouchers.size(), size);
        }
        checkRows(
                mapper.writeNotifications(campaign, vouchers, NotificationService.ISSUED_CONTENT),
                size);
        return size == 1 ? vouchers.getFirst().id() : null;
    }

    private static void checkRows(int actual, int expected) {
        if (actual != expected)
            throw new IllegalStateException(
                    "Expected " + expected + " local issue rows, got " + actual);
    }
}
