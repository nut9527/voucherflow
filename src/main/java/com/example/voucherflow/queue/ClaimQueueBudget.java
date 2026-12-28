package com.example.voucherflow.queue;

import com.example.voucherflow.protection.AdmissionException;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

@Component
public class ClaimQueueBudget {
    static final String ACCEPTED = "vf:{claim-queue}:accepted";
    private static final String SENDING = "vf:{claim-queue}:sending";
    private static final DefaultRedisScript<Long> COMPLETE =
            new DefaultRedisScript<>(
                    """
            for i = 1, #ARGV do
                local reservation = 5 + 2 * (i - 1)
                redis.call('SET', KEYS[reservation + 1], '1', 'EX', 300)
                redis.call('DEL', KEYS[reservation])
            end
            for i = 1, 4 do redis.call('ZREM', KEYS[i], unpack(ARGV)) end
            return #ARGV
            """,
                    Long.class);
    private static final Set<String> THROTTLE_REASONS =
            Set.of(
                    "global-full",
                    "campaign-share",
                    "campaign-age",
                    "feedback-global",
                    "feedback-share");
    private final StringRedisTemplate redis;
    private final ClaimQueueProperties config;
    private final ClaimFeedbackProperties feedback;
    private final MeterRegistry metrics;
    private final DefaultRedisScript<String> script;

    public ClaimQueueBudget(
            StringRedisTemplate redis, ClaimQueueProperties config, MeterRegistry metrics) {
        this(
                redis,
                config,
                metrics,
                new ClaimFeedbackProperties(ClaimFeedbackProperties.Mode.FIXED, Set.of(), 320));
    }

    @Autowired
    public ClaimQueueBudget(
            StringRedisTemplate redis,
            ClaimQueueProperties config,
            MeterRegistry metrics,
            ClaimFeedbackProperties feedback) {
        this.redis = redis;
        this.config = config;
        this.feedback = feedback;
        this.metrics = metrics;
        var resource = new ClassPathResource("redis/claim-queue.lua");
        try {
            // 脚本随应用发布，只在初始化时读取，避免并发入队时反复检查资源修改时间。
            String source = resource.getContentAsString(StandardCharsets.UTF_8);
            script = new DefaultRedisScript<>(source, String.class);
        } catch (IOException ex) {
            throw new UncheckedIOException("Failed to load " + resource.getPath(), ex);
        }
    }

    /** 发送令牌标识本次预约，预约完成或过期后失效。返回 {@code Optional.empty()} 表示该申请已确认入队。 */
    public Optional<String> reserve(long campaignId, UUID id) {
        return reserve("reserve", campaignId, id);
    }

    public Optional<String> reserveForSubmit(long campaignId, UUID id) {
        return reserve("reserve-submit", campaignId, id);
    }

    public boolean previouslyAccepted(long campaignId, UUID id) {
        try {
            return "confirmed".equals(execute("lookup", campaignId, id, ""));
        } catch (DataAccessException ex) {
            throw AdmissionException.unavailable();
        }
    }

    private Optional<String> reserve(String operation, long campaignId, UUID id) {
        String outcome;
        try {
            outcome = execute(operation, campaignId, id, UUID.randomUUID().toString());
        } catch (DataAccessException ex) {
            throw AdmissionException.unavailable();
        }
        if (THROTTLE_REASONS.contains(outcome)) {
            metrics.counter("vf.claim.queue.throttled").increment();
            metrics.counter("vf.claim.queue.throttled.reason", "reason", outcome).increment();
            throw AdmissionException.throttled(1000);
        }
        return "confirmed".equals(outcome) ? Optional.empty() : Optional.of(outcome);
    }

    public void confirmed(long campaignId, UUID id, String token) {
        confirmed(campaignId, id, token, false);
    }

    /** 仅首次确认可返回全局受理排位；未请求或无法确认排位时返回 -1。 */
    public long confirmed(long campaignId, UUID id, String token, boolean includeRank) {
        String reply =
                execute(includeRank ? "confirmed-ranked" : "confirmed", campaignId, id, token);
        if (!includeRank || reply == null) return -1;
        try {
            return Long.parseLong(reply);
        } catch (NumberFormatException ex) {
            return -1;
        }
    }

    public void completed(long campaignId, UUID id) {
        completedBatch(campaignId, List.of(id));
    }

    /** 仅在决定提交后调用。所有键共用一个 Redis Cluster slot，允许安全重试。 */
    public void completedBatch(long campaignId, List<UUID> ids) {
        if (ids.isEmpty() || ids.size() > 32)
            throw new IllegalArgumentException("Expected 1 to 32 committed claims");
        String campaign = "vf:{claim-queue}:campaign:" + campaignId;
        var keys = new ArrayList<String>(4 + 2 * ids.size());
        keys.addAll(List.of(SENDING, ACCEPTED, campaign + ":sending", campaign + ":accepted"));
        var members = new String[ids.size()];
        for (int i = 0; i < ids.size(); i++) {
            members[i] = ids.get(i).toString();
            keys.add("vf:{claim-queue}:reservation:" + members[i]);
            keys.add("vf:{claim-queue}:receipt:" + members[i]);
        }
        Long cleaned = redis.execute(COMPLETE, keys, (Object[]) members);
        if (cleaned == null || cleaned != ids.size())
            throw new IllegalStateException("Could not confirm claim queue cleanup");
    }

    private String execute(String operation, long campaignId, UUID id, String token) {
        String campaign = "vf:{claim-queue}:campaign:" + campaignId;
        return redis.execute(
                script,
                List.of(
                        SENDING,
                        ACCEPTED,
                        "vf:{claim-queue}:reservation:" + id,
                        campaign + ":sending",
                        campaign + ":accepted",
                        campaign + ":repair-offset",
                        ClaimCapacityFeedback.RATE,
                        "vf:{claim-queue}:feedback:admitted",
                        campaign + ":admitted",
                        "vf:{claim-queue}:receipt:" + id),
                operation,
                id.toString(),
                Long.toString(
                        Math.max(1, config.serviceRate() * config.queueBudget().toMillis() / 1000)),
                Long.toString(config.queueBudget().toMillis()),
                Long.toString(config.requestTimeout().multipliedBy(3).toMillis()),
                token,
                feedback.enforces(campaignId) ? "1" : "0",
                Integer.toString(feedback.maxRate()));
    }
}
