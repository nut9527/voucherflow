package com.example.voucherflow.queue;

import com.example.voucherflow.campaign.model.ClaimDispatch;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(
        name = "voucherflow.metrics.enabled",
        havingValue = "true",
        matchIfMissing = true)
public class ClaimQueueMetrics {
    private static final Logger log = LoggerFactory.getLogger(ClaimQueueMetrics.class);
    // PENDING 包含延期重试，最老等待从受理开始计算，不能用被重试更新的 available_at。
    private static final String INBOX_SAMPLE =
            """
            SELECT COUNT(*), COALESCE(GREATEST(0, TIMESTAMPDIFF(MICROSECOND, MIN(accepted_at), UTC_TIMESTAMP(3))), 0)
            FROM claim_inbox FORCE INDEX (ix_claim_inbox_due)
            WHERE status='PENDING'
            """;
    private static final DefaultRedisScript<List> SAMPLE =
            new DefaultRedisScript<>(
                    """
            local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')[2]
            if not oldest then return {0, 0} end
            local t = redis.call('TIME')
            local now = t[1] * 1000 + math.floor(t[2] / 1000)
            return {redis.call('ZCARD', KEYS[1]), math.max(0, now - oldest)}
            """,
                    List.class);

    record Sample(double pending, double oldestSeconds) {
        private static final Sample UNKNOWN = new Sample(Double.NaN, Double.NaN);
    }

    private static final class Backlog {
        private volatile Sample sample = Sample.UNKNOWN;

        Backlog(MeterRegistry metrics, ClaimDispatch dispatch) {
            var tags = Tags.of("dispatch", dispatch.name());
            metrics.gauge("vf.claim.channel.pending", tags, this, b -> b.sample.pending());
            metrics.gauge(
                    "vf.claim.channel.oldest.pending.seconds",
                    tags,
                    this,
                    b -> b.sample.oldestSeconds());
        }
    }

    static Counter committed(MeterRegistry metrics, ClaimDispatch dispatch) {
        return metrics.counter("vf.claim.channel.committed", "dispatch", dispatch.name());
    }

    private final StringRedisTemplate redis;
    private final JdbcTemplate jdbc;
    private final Backlog broker;
    private final Backlog inbox;

    @Value("${voucherflow.sql-admission.mode:off}")
    private String sqlMode = "off";

    public ClaimQueueMetrics(
            StringRedisTemplate redis,
            JdbcTemplate jdbc,
            MeterRegistry metrics,
            ClaimQueueProperties queue,
            @Value("${voucherflow.messaging.inbox-producer-enabled:false}") boolean inboxProducer,
            @Value("${voucherflow.messaging.inbox-worker-enabled:false}") boolean inboxWorker) {
        this.redis = redis;
        this.jdbc = jdbc;
        broker = queue.enabled() ? new Backlog(metrics, ClaimDispatch.BROKER) : null;
        inbox = inboxProducer || inboxWorker ? new Backlog(metrics, ClaimDispatch.SQL_INBOX) : null;
        if (broker != null) {
            // 历史指标只反映 Broker 已受理集合。与带通道标签的指标共用采样。
            metrics.gauge("vf.claim.queue.pending", broker, b -> b.sample.pending());
            metrics.gauge(
                    "vf.claim.queue.oldest.pending.seconds", broker, b -> b.sample.oldestSeconds());
        }
    }

    @Scheduled(fixedDelayString = "${voucherflow.metrics.interval-ms:15000}")
    public void refresh() {
        if ("off".equalsIgnoreCase(sqlMode)) refreshInbox();
        if (broker != null) broker.sample = sampleBroker();
    }

    /** 开启 SQL 反馈时由每秒的反馈任务复用同一份指标，避免两组定时查询。 */
    Sample refreshInbox() {
        if (inbox == null) return Sample.UNKNOWN;
        inbox.sample = sampleInbox();
        return inbox.sample;
    }

    private Sample sampleInbox() {
        try {
            return jdbc.queryForObject(
                    INBOX_SAMPLE,
                    (rs, row) -> new Sample(rs.getLong(1), rs.getLong(2) / 1_000_000d));
        } catch (DataAccessException ex) {
            log.warn("SQL inbox metrics unavailable: {}", ex.getClass().getSimpleName());
            return Sample.UNKNOWN;
        }
    }

    private Sample sampleBroker() {
        try {
            List<?> sample = redis.execute(SAMPLE, List.of(ClaimQueueBudget.ACCEPTED));
            return new Sample(
                    ((Number) sample.get(0)).doubleValue(),
                    ((Number) sample.get(1)).doubleValue() / 1000);
        } catch (DataAccessException ex) {
            log.warn("Broker queue metrics unavailable: {}", ex.getClass().getSimpleName());
            return Sample.UNKNOWN;
        }
    }
}
