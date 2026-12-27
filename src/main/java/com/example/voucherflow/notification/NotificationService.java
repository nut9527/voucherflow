package com.example.voucherflow.notification;

import com.example.voucherflow.common.PageQuery;
import com.example.voucherflow.common.PageResult;
import com.example.voucherflow.identity.CurrentUser;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class NotificationService {
    public static final String ISSUED_CONTENT = "权益已发放，可在券包中查看。";
    private final JdbcTemplate jdbc;
    private final CurrentUser currentUser;

    public NotificationService(JdbcTemplate jdbc, CurrentUser currentUser) {
        this.jdbc = jdbc;
        this.currentUser = currentUser;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void record(long userId, long orderId, Long voucherId) {
        jdbc.update(
                """
                INSERT INTO notifications(user_id,order_id,voucher_id,channel,content)
                VALUES(?,?,?,'IN_APP',
                    CASE WHEN EXISTS (SELECT 1 FROM user_vouchers WHERE id=? AND issued_at>=expires_at)
                         THEN '出券时已过核销截止时间，请联系门店复核。' ELSE ? END)
                """,
                userId,
                orderId,
                voucherId,
                voucherId,
                voucherId == null ? "权益发放未完成，预留名额已释放。" : ISSUED_CONTENT);
    }

    public PageResult<Summary> ownedPage(PageQuery query) {
        var rows =
                jdbc.query(
                        """
                SELECT id,order_id,voucher_id,channel,content,created_at FROM notifications
                WHERE user_id=? AND id>? ORDER BY id LIMIT ?
                """,
                        (rs, n) ->
                                new Summary(
                                        rs.getString(1),
                                        rs.getString(2),
                                        rs.getString(3),
                                        rs.getString(4),
                                        rs.getString(5),
                                        rs.getObject(6, LocalDateTime.class)
                                                .toInstant(ZoneOffset.UTC)),
                        currentUser.requireUserId(),
                        query.afterId(),
                        query.size() + 1);
        return PageResult.of(rows, query.size(), Summary::id);
    }

    public record Summary(
            String id,
            String orderId,
            String voucherId,
            String channel,
            String content,
            Instant createdAt) {}
}
