package com.example.voucherflow.issuance;

import com.example.voucherflow.campaign.model.CampaignRow;
import com.example.voucherflow.issuance.mapper.LocalIssueMapper;
import com.example.voucherflow.notification.NotificationService;
import com.example.voucherflow.redemption.model.VoucherRow;
import java.util.List;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** 按已插入订单的业务唯一键，完成直领和排队领取的流水、券与通知。 */
@Service
public class LocalIssueWriter {
    private final LocalIssueMapper mapper;

    public LocalIssueWriter(LocalIssueMapper mapper) {
        this.mapper = mapper;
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
        checkRows(mapper.insertNotifications(campaign, users, NotificationService.ISSUED_CONTENT), size);
        return voucherId;
    }

    private static void checkRows(int actual, int expected) {
        if (actual != expected) throw new IllegalStateException("Expected " + expected + " local issue rows, got " + actual);
    }
}
