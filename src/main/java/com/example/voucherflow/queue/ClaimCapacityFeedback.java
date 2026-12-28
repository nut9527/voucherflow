package com.example.voucherflow.queue;

import com.example.voucherflow.campaign.model.ClaimDispatch;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** API 和 Worker 每秒上报本进程增量；Redis 使用自身时间在同一个窗口内汇总。 */
@Component
@ConditionalOnProperty(name = "voucherflow.messaging.enabled", havingValue = "true")
public class ClaimCapacityFeedback {
    static final String SAMPLES = "vf:{claim-queue}:feedback:samples";
    static final String RATE = "vf:{claim-queue}:feedback:rate";
    private static final RedisScript<List> SAMPLE =
            RedisScript.of(new ClassPathResource("redis/claim-feedback.lua"), List.class);
    private final StringRedisTemplate redis;
    private final ClaimFeedbackProperties feedback;
    private final ClaimQueueProperties queue;
    private final Counter commits;
    private final boolean reports;
    private final Counter redemptions;
    private final Counter slowRedemptions;
    private long previousCommits;
    private long previousRedemptions;
    private long previousSlow;
    private volatile double recommendation = Double.NaN;
    private volatile double commitRate = Double.NaN;
    private volatile double oldestMillis = Double.NaN;
    private volatile double slowFraction = Double.NaN;

    public ClaimCapacityFeedback(
            StringRedisTemplate redis,
            ClaimFeedbackProperties feedback,
            ClaimQueueProperties queue,
            MeterRegistry metrics) {
        this(redis, feedback, queue, metrics, "app");
    }

    @Autowired
    ClaimCapacityFeedback(
            StringRedisTemplate redis,
            ClaimFeedbackProperties feedback,
            ClaimQueueProperties queue,
            MeterRegistry metrics,
            @Value("${voucherflow.runtime.role:app}") String role) {
        this.redis = redis;
        this.feedback = feedback;
        this.queue = queue;
        // 热门 SQL 入口与 SQL Worker 不采集 Broker 反馈。旧部署的 Broker 消费者仍须上报。
        reports = queue.consumerEnabled() || !("hot".equals(role) || "worker".equals(role));
        commits = ClaimQueueMetrics.committed(metrics, ClaimDispatch.BROKER);
        redemptions = metrics.counter("vf.redemption.attempts");
        slowRedemptions = metrics.counter("vf.redemption.above.300ms");
        metrics.gauge("vf.claim.feedback.recommended.rate", this, f -> f.recommendation);
        metrics.gauge("vf.claim.feedback.commit.rate", this, f -> f.commitRate);
        metrics.gauge("vf.claim.feedback.oldest.millis", this, f -> f.oldestMillis);
        metrics.gauge("vf.claim.feedback.slow.redemption.fraction", this, f -> f.slowFraction);
    }

    @Scheduled(fixedDelay = 1000)
    public void sample() {
        if (!reports || feedback.mode() == ClaimFeedbackProperties.Mode.FIXED) return;
        long currentCommits = (long) commits.count();
        long currentSlow = (long) slowRedemptions.count();
        long currentRedemptions = (long) redemptions.count();
        try {
            List<?> result =
                    redis.execute(
                            SAMPLE,
                            List.of(SAMPLES, RATE, ClaimQueueBudget.ACCEPTED),
                            Long.toString(currentCommits - previousCommits),
                            Long.toString(currentRedemptions - previousRedemptions),
                            Long.toString(currentSlow - previousSlow),
                            Integer.toString(feedback.maxRate()),
                            Integer.toString(queue.serviceRate()),
                            Long.toString(queue.queueBudget().toMillis()));
            recommendation = ((Number) result.get(0)).doubleValue();
            commitRate = ((Number) result.get(1)).doubleValue() / 3;
            oldestMillis = ((Number) result.get(2)).doubleValue();
            slowFraction = ((Number) result.get(3)).doubleValue() / 1000;
        } catch (DataAccessException unavailable) {
            recommendation = commitRate = oldestMillis = slowFraction = Double.NaN;
        } finally {
            // 超时可能已经提交。旧窗口的样本不可计入恢复后的新窗口。
            previousCommits = currentCommits;
            previousRedemptions = currentRedemptions;
            previousSlow = currentSlow;
        }
    }
}
