package com.example.voucherflow.queue;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.queue.mapper.ClaimInboxAdmissionMapper.Existing;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/** Broker 受理清单。每次数据库写入独立提交，不跨网络发送持有事务。 未确认的意向只允许同一顾客再次提交时重试，清单本身不驱动投递。 */
@Component
public class BrokerClaimAdmissions {
    enum Action {
        SEND,
        CONFIRMED,
        DECIDED
    }

    private final JdbcTemplate jdbc;
    private final long leaseMicros;
    private final MeterRegistry metrics;
    private final long waitMillis;
    private InboxReceiptLookup lookup;
    private boolean closed;

    public BrokerClaimAdmissions(
            JdbcTemplate jdbc, ClaimQueueProperties config, MeterRegistry metrics) {
        this.jdbc = jdbc;
        this.metrics = metrics;
        this.waitMillis = Math.max(1, config.requestTimeout().toMillis());
        this.leaseMicros = config.requestTimeout().multipliedBy(3).toNanos() / 1000;
    }

    long leaseMillis() {
        return Math.max(1, leaseMicros / 1000);
    }

    Action begin(ClaimCommand command, UUID token) {
        String id = command.claimId().toString();
        try {
            int created =
                    jdbc.update(
                            """
                    INSERT INTO broker_claim_admissions
                        (claim_id,campaign_id,user_id,engine_version,submitted_at,sending_token,sending_until)
                    SELECT ?,?,?,?,?,?,TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(3))
                    WHERE NOT EXISTS (
                        SELECT 1 FROM claim_results WHERE claim_id=? AND campaign_id=? AND user_id=?
                          AND (order_id IS NOT NULL OR rejection IS NOT NULL))
                    """,
                            id,
                            command.campaignId(),
                            command.userId(),
                            command.engineVersion(),
                            LocalDateTime.ofInstant(command.submittedAt(), ZoneOffset.UTC),
                            token.toString(),
                            leaseMicros,
                            id,
                            command.campaignId(),
                            command.userId());
            return created == 1 ? Action.SEND : Action.DECIDED;
        } catch (DuplicateKeyException duplicate) {
            // 即便 Redis 预约丢失，已确认和已决定的申请也只找回原回执。
            int reclaimed =
                    jdbc.update(
                            """
                    UPDATE broker_claim_admissions
                    SET sending_token=?,sending_until=TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(3))
                    WHERE claim_id=? AND campaign_id=? AND user_id=? AND engine_version=?
                      AND confirmed_at IS NULL AND (sending_until IS NULL OR sending_until<=UTC_TIMESTAMP(3))
                      AND NOT EXISTS (
                        SELECT 1 FROM claim_results WHERE claim_id=? AND (order_id IS NOT NULL OR rejection IS NOT NULL))
                    """,
                            token.toString(),
                            leaseMicros,
                            id,
                            command.campaignId(),
                            command.userId(),
                            command.engineVersion(),
                            id);
            if (reclaimed == 1) return Action.SEND;
            return jdbc
                    .query(
                            """
                    SELECT r.order_id IS NOT NULL OR r.rejection IS NOT NULL AS decided
                    FROM broker_claim_admissions a
                    LEFT JOIN claim_results r ON r.claim_id=a.claim_id AND r.campaign_id=a.campaign_id AND r.user_id=a.user_id
                    WHERE a.claim_id=? AND a.campaign_id=? AND a.user_id=? AND a.engine_version=?
                      AND (a.confirmed_at IS NOT NULL OR r.order_id IS NOT NULL OR r.rejection IS NOT NULL)
                    """,
                            (rs, i) -> rs.getBoolean("decided") ? Action.DECIDED : Action.CONFIRMED,
                            id,
                            command.campaignId(),
                            command.userId(),
                            command.engineVersion())
                    .stream()
                    .findFirst()
                    .orElseThrow(() -> new BusinessException(ErrorCode.RESULT_UNKNOWN));
        }
    }

    void release(UUID id, UUID token) {
        jdbc.update(
                """
                UPDATE broker_claim_admissions SET sending_token=NULL,sending_until=NULL
                WHERE claim_id=? AND sending_token=? AND confirmed_at IS NULL
                """,
                id.toString(),
                token.toString());
    }

    void confirm(UUID id) {
        // 迟到的成功 ACK 仍能证明同一申请已送达。旧请求的失败不得覆盖成功或释放新租约。
        int changed =
                jdbc.update(
                        """
                UPDATE broker_claim_admissions
                SET confirmed_at=COALESCE(confirmed_at,UTC_TIMESTAMP(3)),sending_token=NULL,sending_until=NULL
                WHERE claim_id=?
                """,
                        id.toString());
        if (changed != 1 && !confirmed(id)) throw new BusinessException(ErrorCode.RESULT_UNKNOWN);
    }

    boolean confirmed(UUID id) {
        return Boolean.TRUE.equals(
                jdbc.queryForObject(
                        """
                SELECT EXISTS (SELECT 1 FROM broker_claim_admissions WHERE claim_id=? AND confirmed_at IS NOT NULL)
                """,
                        Boolean.class,
                        id.toString()));
    }

    boolean previouslyConfirmed(long campaign, long user, UUID id) {
        return lookup().check(campaign, user, id);
    }

    private synchronized InboxReceiptLookup lookup() {
        if (closed) throw new BusinessException(ErrorCode.RESULT_UNKNOWN);
        if (lookup == null) lookup = new InboxReceiptLookup(this, metrics, waitMillis);
        return lookup;
    }

    List<Existing> confirmedForCampaign(long campaign, List<Long> users) {
        return jdbc.query(
                """
                SELECT user_id,claim_id FROM broker_claim_admissions
                WHERE campaign_id=? AND confirmed_at IS NOT NULL AND user_id IN (%s)
                """
                        .formatted(String.join(",", Collections.nCopies(users.size(), "?"))),
                statement -> {
                    statement.setQueryTimeout((int) Math.ceil(waitMillis / 1000.0));
                    statement.setLong(1, campaign);
                    for (int i = 0; i < users.size(); i++) statement.setLong(i + 2, users.get(i));
                },
                (rs, i) -> new Existing(rs.getLong(1), rs.getString(2)));
    }

    @PreDestroy
    synchronized void close() {
        closed = true;
        if (lookup != null) lookup.close();
    }
}
