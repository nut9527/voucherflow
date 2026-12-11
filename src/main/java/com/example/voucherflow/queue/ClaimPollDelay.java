package com.example.voucherflow.queue;

import java.util.UUID;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/** 根据全局受理队列中的大致位置，建议顾客查询领取结果的间隔。 */
@Component
public class ClaimPollDelay {
    private final StringRedisTemplate redis;
    private final ClaimQueueProperties config;
    private final boolean enabled;
    private final boolean initialBackoff;

    public ClaimPollDelay(
            StringRedisTemplate redis,
            ClaimQueueProperties config,
            @Value("${voucherflow.messaging.status-poll-optimization:true}") boolean enabled,
            @Value("${voucherflow.messaging.initial-poll-backoff:false}") boolean initialBackoff) {
        this.redis = redis;
        this.config = config;
        this.enabled = enabled;
        this.initialBackoff = enabled && initialBackoff;
    }

    int seconds(UUID claimId) {
        if (!enabled) return 1;
        try {
            Long rank = redis.opsForZSet().rank(ClaimQueueBudget.ACCEPTED, claimId.toString());
            return rank == null ? 1 : secondsForRank(claimId, rank, 5);
        } catch (DataAccessException ex) {
            return 1;
        }
    }

    boolean initialBackoffEnabled() {
        return initialBackoff;
    }

    int firstSeconds(UUID claimId, long rank) {
        return initialBackoff ? secondsForRank(claimId, rank, 3) : 1;
    }

    private int secondsForRank(UUID claimId, long rank, int maximum) {
        if (rank < config.serviceRate()) return 1;
        // 受理顺序与消费顺序可能不同，限制最长间隔并分散同批顾客的查询。
        int delay = 1 + (int) Math.min(maximum - 1L, rank / config.serviceRate());
        return delay - Math.floorMod(claimId.hashCode(), 2);
    }
}
