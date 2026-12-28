package com.example.voucherflow.redemption.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.example.voucherflow.redemption.model.RedemptionRow;
import java.util.Optional;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Select;

/** 写入和查询券的唯一核销回执。 */
@Mapper
public interface RedemptionMapper extends BaseMapper<RedemptionRow> {
    /** 持共享锁读取店员的当前门店，确保核销事务提交前角色和归属保持一致。 */
    @Select(
            "SELECT store_id FROM users WHERE id=#{id} AND role='CLERK' AND clerk_disabled_at IS NULL FOR SHARE")
    Long clerkStore(long id);

    default Optional<RedemptionRow> findByVoucherId(long voucherId) {
        var query =
                Wrappers.<RedemptionRow>lambdaQuery().eq(RedemptionRow::getVoucherId, voucherId);
        return Optional.ofNullable(selectOne(query));
    }
}
