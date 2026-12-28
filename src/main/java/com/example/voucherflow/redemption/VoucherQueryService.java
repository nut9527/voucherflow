package com.example.voucherflow.redemption;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.common.PageQuery;
import com.example.voucherflow.common.PageResult;
import com.example.voucherflow.identity.CurrentUser;
import com.example.voucherflow.redemption.mapper.VoucherMapper;
import com.example.voucherflow.redemption.model.VoucherRow;
import com.example.voucherflow.redemption.model.VoucherStatus;
import java.time.Clock;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.springframework.stereotype.Service;

/** 持券人可在单券详情中查看核销码，券包列表和管理员详情均隐藏核销码。 */
@Service
public class VoucherQueryService {
    private final VoucherMapper vouchers;
    private final CurrentUser currentUser;
    private final Clock clock;

    public VoucherQueryService(VoucherMapper vouchers, CurrentUser currentUser, Clock clock) {
        this.vouchers = vouchers;
        this.currentUser = currentUser;
        this.clock = clock;
    }

    public VoucherDtos.Detail ownedDetail(long id) {
        return ownedDetailForUser(id, currentUser.requireUserId());
    }

    /** 调用方须传入已完成鉴权的持券人，供异步请求复用本人券详情。 */
    public VoucherDtos.Detail ownedDetailForUser(long id, long authenticatedUserId) {
        return detail(
                vouchers.findOwned(id, authenticatedUserId)
                        .orElseThrow(() -> new BusinessException(ErrorCode.NOT_FOUND)),
                true);
    }

    /** 已鉴权的券号与持券人逐一配对，供同一批异步响应查询。 */
    public Map<VoucherOwnerKey, VoucherDtos.Detail> ownedDetailsForUsers(
            List<VoucherOwnerKey> owners) {
        Map<VoucherOwnerKey, VoucherDtos.Detail> result = new HashMap<>();
        if (!owners.isEmpty()) {
            for (var row : vouchers.findOwnedBatch(owners)) {
                result.put(new VoucherOwnerKey(row.getId(), row.getUserId()), detail(row, true));
            }
        }
        return result;
    }

    public PageResult<VoucherDtos.Detail> ownedPage(PageQuery page) {
        var rows =
                vouchers
                        .findOwnedPage(currentUser.requireUserId(), page.afterId(), page.size() + 1)
                        .stream()
                        .map(row -> detail(row, false))
                        .toList();
        return PageResult.of(rows, page.size(), VoucherDtos.Detail::id);
    }

    public VoucherDtos.Detail adminDetail(long id) {
        currentUser.requireAdminId();
        return detail(
                vouchers.findById(id).orElseThrow(() -> new BusinessException(ErrorCode.NOT_FOUND)),
                false);
    }

    private VoucherDtos.Detail detail(VoucherRow row, boolean includeCode) {
        // 已核销优先于过期展示；未使用券无需定时改库即可展示过期状态。
        String state =
                row.getStatus() == VoucherStatus.USED
                        ? "USED"
                        : !clock.instant().isBefore(row.getExpiresAt()) ? "EXPIRED" : "UNUSED";
        return new VoucherDtos.Detail(
                row.getId().toString(),
                Long.toString(row.getOrderId()),
                Long.toString(row.getCampaignId()),
                row.getCampaignName(),
                state,
                row.getIssuedAt(),
                row.getExpiresAt(),
                row.getUsedAt(),
                Objects.toString(row.getStoreId(), null),
                row.getStoreName(),
                row.getRedeemableItem(),
                row.getUsageRules(),
                includeCode ? row.getRedemptionCode() : null);
    }
}
