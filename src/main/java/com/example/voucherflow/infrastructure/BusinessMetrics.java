package com.example.voucherflow.infrastructure;

import io.micrometer.core.instrument.MeterRegistry;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** 定时汇总履约停滞与对账差异，供监控系统读取业务指标。 */
@Component
@ConditionalOnProperty(
        prefix = "voucherflow.metrics",
        name = "enabled",
        havingValue = "true",
        matchIfMissing = true)
public class BusinessMetrics {
    private static final Logger log = LoggerFactory.getLogger(BusinessMetrics.class);
    private final JdbcTemplate jdbc;
    private final AtomicLong paused = new AtomicLong();
    private final AtomicLong oldestReservation = new AtomicLong();
    private final AtomicLong openDifferences = new AtomicLong();
    private final AtomicLong lastRefresh = new AtomicLong();

    public BusinessMetrics(JdbcTemplate jdbc, MeterRegistry registry) {
        this.jdbc = jdbc;
        registry.gauge("vf.fulfillment.paused", paused);
        registry.gauge("vf.fulfillment.oldest.reservation.seconds", oldestReservation);
        registry.gauge("vf.reconciliation.open", openDifferences);
        registry.gauge("vf.metrics.last.refresh.epoch.seconds", lastRefresh);
    }

    @Scheduled(fixedDelayString = "${voucherflow.metrics.interval-ms:15000}")
    public void refresh() {
        try {
            paused.set(count("SELECT COUNT(*) FROM fulfillment_orders WHERE job_state='PAUSED'"));
            oldestReservation.set(
                    count(
                            """
                                    SELECT COALESCE(TIMESTAMPDIFF(SECOND,MIN(created_at),UTC_TIMESTAMP(3)),0)
                                    FROM (
                                        SELECT MIN(created_at) AS created_at FROM fulfillment_orders WHERE status='PENDING'
                                        UNION ALL
                                        SELECT MIN(created_at) FROM fulfillment_orders WHERE status='UNKNOWN'
                                    ) oldest
                                    """));
            openDifferences.set(
                    count(
                            """
                                    SELECT COUNT(DISTINCT order_id) FROM reconciliation_diffs
                                    WHERE state IN ('OPEN','NEEDS_RECHECK','REVIEW_ONLY')
                                    """));
            // 全部查询完成后才更新时间，便于监控判断本轮指标是否刷新成功。
            lastRefresh.set(count("SELECT UNIX_TIMESTAMP(UTC_TIMESTAMP())"));
        } catch (DataAccessException ex) {
            log.warn("Business metrics refresh unavailable", ex);
        }
    }

    private long count(String sql) {
        return jdbc.queryForObject(sql, Long.class);
    }
}
