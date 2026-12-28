package com.example.voucherflow.redemption;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.common.PageQuery;
import com.example.voucherflow.common.PageResult;
import com.example.voucherflow.identity.CurrentUser;
import com.example.voucherflow.redemption.mapper.RedemptionMapper;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

/** 按首次核销的门店与时间交班。只读取唯一回执，不返回顾客信息或券码。 */
@Service
public class RedemptionShiftQuery {
    public record Receipt(
            String id,
            String voucherId,
            String operatorId,
            Instant createdAt,
            String storeId,
            String campaignId) {}

    public record Shift(
            String storeId,
            Instant from,
            Instant until,
            long total,
            List<Receipt> items,
            String nextCursor) {}

    // 门店关联异常的记录交由管理员统计诊断，不能向错误门店泄露另一门店的业务明细。
    private static final String WINDOW =
            """
            FROM redemption_records r
            JOIN user_vouchers v ON v.id=r.voucher_id AND v.store_id=r.store_id
            JOIN campaigns c ON c.id=v.campaign_id AND c.store_id=r.store_id
            WHERE r.store_id=? AND r.created_at>=? AND r.created_at<?
            """;

    private final JdbcTemplate jdbc;
    private final CurrentUser user;
    private final RedemptionMapper redemptions;

    public RedemptionShiftQuery(JdbcTemplate jdbc, CurrentUser user, RedemptionMapper redemptions) {
        this.jdbc = jdbc;
        this.user = user;
        this.redemptions = redemptions;
    }

    @Transactional(isolation = Isolation.REPEATABLE_READ)
    public Shift clerkShift(long storeId, Instant from, Instant until, PageQuery page) {
        // 与核销共用当前店员行的共享锁，旧会话不能凭登录时的归属调阅原门店回执。
        var current = redemptions.clerkStore(user.requireClerkId());
        if (current == null || current != storeId) throw new BusinessException(ErrorCode.FORBIDDEN);
        return read(storeId, from, until, page);
    }

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    public Shift adminShift(long storeId, Instant from, Instant until, PageQuery page) {
        user.requireAdminId();
        if (!Boolean.TRUE.equals(
                jdbc.queryForObject(
                        "SELECT EXISTS(SELECT 1 FROM stores WHERE id=?)",
                        Boolean.class,
                        storeId))) {
            throw new BusinessException(ErrorCode.NOT_FOUND);
        }
        return read(storeId, from, until, page);
    }

    private Shift read(long storeId, Instant from, Instant until, PageQuery page) {
        if (!from.isBefore(until)
                || from.isBefore(Instant.parse("1000-01-01T00:00:00Z"))
                || until.isAfter(Instant.parse("9999-12-31T23:59:59.999Z"))) {
            throw new BusinessException(ErrorCode.VALIDATION_ERROR, "班次时间范围无效");
        }
        var start = boundary(from);
        var end = boundary(until);
        long total =
                jdbc.queryForObject("SELECT COUNT(*) " + WINDOW, Long.class, storeId, start, end);
        var rows =
                jdbc.query(
                        """
                SELECT r.id,r.voucher_id,r.operator_id,r.created_at,r.store_id,v.campaign_id
                """
                                + WINDOW
                                + " AND r.id>? ORDER BY r.id LIMIT ?",
                        (r, n) ->
                                new Receipt(
                                        r.getString("id"),
                                        r.getString("voucher_id"),
                                        r.getString("operator_id"),
                                        r.getObject("created_at", LocalDateTime.class)
                                                .toInstant(ZoneOffset.UTC),
                                        r.getString("store_id"),
                                        r.getString("campaign_id")),
                        storeId,
                        start,
                        end,
                        page.afterId(),
                        page.size() + 1);
        var result = PageResult.of(rows, page.size(), Receipt::id);
        return new Shift(
                Long.toString(storeId), from, until, total, result.items(), result.nextCursor());
    }

    // DATETIME(3) 只存毫秒。左闭右开区间的两端都向上取整，避免驱动将亚毫秒截断。
    private static LocalDateTime boundary(Instant instant) {
        var ceiling = instant.plusNanos(999_999).truncatedTo(ChronoUnit.MILLIS);
        return LocalDateTime.ofInstant(ceiling, ZoneOffset.UTC);
    }
}
