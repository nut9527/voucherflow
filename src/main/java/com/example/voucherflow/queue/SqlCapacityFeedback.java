package com.example.voucherflow.queue;

import com.example.voucherflow.campaign.model.ClaimDispatch;
import com.example.voucherflow.protection.SqlAdmissionBudget;
import com.example.voucherflow.protection.SqlAdmissionProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** 所有角色上报进程内增量，仅全局指标实例读待办索引并发布共享建议值。 */
@Component
public class SqlCapacityFeedback {
    static final String SAMPLES = SqlAdmissionBudget.PREFIX + "samples";
    public static final String HISTORY = SqlAdmissionBudget.PREFIX + "history";
    private static final List<String> KEYS = List.of(SAMPLES, SqlAdmissionBudget.RATE, HISTORY);
    private static final RedisScript<List> REPORT =
            RedisScript.of(new ClassPathResource("redis/sql-feedback.lua"), List.class);
    private final StringRedisTemplate redis;
    private final SqlAdmissionProperties config;
    private final String policy;
    private final ObjectProvider<ClaimQueueMetrics> backlog;
    private final MeterRegistry metrics;
    private final Counter commits, storeErrors, ingressSaturated;
    private long previousCommits,
            previousErrors,
            previousBorrows,
            previousMicros,
            previousSaturated;
    private volatile Reading reading = Reading.UNKNOWN;

    private record Reading(
            double rate,
            double commits,
            double pending,
            double oldest,
            double waiters,
            double errors,
            double borrowMillis) {
        static final Reading UNKNOWN =
                new Reading(
                        Double.NaN,
                        Double.NaN,
                        Double.NaN,
                        Double.NaN,
                        Double.NaN,
                        Double.NaN,
                        Double.NaN);
    }

    public SqlCapacityFeedback(
            StringRedisTemplate redis,
            SqlAdmissionProperties config,
            ObjectProvider<ClaimQueueMetrics> backlog,
            MeterRegistry metrics) {
        this(redis, config, backlog, metrics, "legacy");
    }

    @Autowired
    SqlCapacityFeedback(
            StringRedisTemplate redis,
            SqlAdmissionProperties config,
            ObjectProvider<ClaimQueueMetrics> backlog,
            MeterRegistry metrics,
            @Value("${voucherflow.sql-admission.feedback-policy:legacy}") String policy) {
        this.policy = policy.toLowerCase(Locale.ROOT);
        if (!this.policy.equals("legacy") && !this.policy.equals("balanced")) {
            throw new IllegalArgumentException("Expected SQL feedback policy legacy or balanced");
        }
        this.redis = redis;
        this.config = config;
        this.backlog = backlog;
        this.metrics = metrics;
        commits = ClaimQueueMetrics.committed(metrics, ClaimDispatch.SQL_INBOX);
        storeErrors = metrics.counter("vf.store.capacity.errors");
        ingressSaturated = metrics.counter("vf.claim.ingress.saturated");
        String prefix = "vf.claim.sql.feedback.";
        metrics.gauge(prefix + "recommended.rate", this, f -> f.reading.rate());
        metrics.gauge(prefix + "commit.rate", this, f -> f.reading.commits());
        metrics.gauge(prefix + "pending", this, f -> f.reading.pending());
        metrics.gauge(prefix + "oldest.millis", this, f -> f.reading.oldest());
        metrics.gauge(prefix + "connection.waiters", this, f -> f.reading.waiters());
        metrics.gauge(prefix + "connection.millis", this, f -> f.reading.borrowMillis());
        metrics.gauge(prefix + "store.errors", this, f -> f.reading.errors());
    }

    @Scheduled(fixedDelay = 1000)
    public void sample() {
        if (config.mode() == SqlAdmissionProperties.Mode.OFF) return;
        long completed = (long) commits.count(), errors = (long) storeErrors.count();
        long saturated = (long) ingressSaturated.count();
        long borrows = 0, micros = 0;
        for (var timer : metrics.find("hikaricp.connections.acquire").timers()) {
            borrows += timer.count();
            micros += (long) timer.totalTime(TimeUnit.MICROSECONDS);
        }
        int waiting =
                (int)
                        metrics.find("hikaricp.connections.pending").gauges().stream()
                                .mapToDouble(Gauge::value)
                                .sum();
        var collector = backlog.getIfAvailable();
        var sample = collector == null ? null : collector.refreshInbox();
        boolean valid = sample != null && Double.isFinite(sample.pending());
        try {
            List<?> values =
                    redis.execute(
                            REPORT,
                            KEYS,
                            delta(completed, previousCommits),
                            delta(errors, previousErrors),
                            Integer.toString(waiting),
                            delta(borrows, previousBorrows),
                            delta(micros, previousMicros),
                            valid ? Long.toString((long) sample.pending()) : "-1",
                            valid ? Long.toString((long) (sample.oldestSeconds() * 1000)) : "-1",
                            Integer.toString(config.maxRate()),
                            policy,
                            delta(saturated, previousSaturated));
            reading =
                    new Reading(
                            value(values, 0),
                            value(values, 1) / 3,
                            value(values, 2),
                            value(values, 3),
                            value(values, 4),
                            value(values, 5),
                            value(values, 6) / 1000);
        } catch (DataAccessException unavailable) {
            reading = Reading.UNKNOWN;
        } finally {
            // 超时可能已经提交，不能将同一增量重放到下一个窗口。
            previousCommits = completed;
            previousErrors = errors;
            previousBorrows = borrows;
            previousMicros = micros;
            previousSaturated = saturated;
        }
    }

    private static String delta(long current, long last) {
        return Long.toString(Math.max(0, current - last));
    }

    private static double value(List<?> data, int index) {
        long value = ((Number) data.get(index)).longValue();
        return value < 0 ? Double.NaN : value;
    }
}
