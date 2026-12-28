package com.example.voucherflow.queue;

import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

/** 只在提示发送线程上访问。频道不持久化，订阅连接断开后 Redis 自动移除。 */
final class InboxWorkerChannels {
    static final String PREFIX = "vf:claim:inbox:ready:v2:";
    private static final Pattern WORKER =
            Pattern.compile(
                    Pattern.quote(PREFIX)
                            + "[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}");
    private static final RedisScript<List> DISCOVER =
            RedisScript.of("return redis.call('PUBSUB','CHANNELS',ARGV[1])", List.class);

    private final StringRedisTemplate redis;
    private final boolean singlePrimary;
    private List<String> workers = List.of();
    private long refreshed;
    private boolean initialized;
    private int cursor = ThreadLocalRandom.current().nextInt();

    InboxWorkerChannels(StringRedisTemplate redis) {
        this.redis = redis;
        // 集群的 CHANNELS 只有单节点视图，沿用公共频道。
        singlePrimary =
                redis.getConnectionFactory() instanceof LettuceConnectionFactory factory
                        && !factory.isClusterAware();
    }

    boolean sendToOne(String campaign) {
        if (!singlePrimary) return false;
        long now = System.nanoTime();
        if (!initialized || now - refreshed >= TimeUnit.SECONDS.toNanos(1)) {
            refreshed = now;
            initialized = true;
            workers = discover();
        }
        if (workers.isEmpty()) return false;
        String target = workers.get(Math.floorMod(cursor++, workers.size()));
        // 只有明确无订阅者才补发广播。超时等结果未知的情况交给后续提示与主库扫描。
        Long listeners = redis.convertAndSend(target, campaign);
        if (listeners == null) throw new IllegalStateException("Missing inbox publish result");
        if (listeners > 0) return true;
        workers = workers.stream().filter(channel -> !channel.equals(target)).toList();
        return false;
    }

    private List<String> discover() {
        try {
            List<?> channels = redis.execute(DISCOVER, List.of(), PREFIX + "*");
            if (channels == null) return List.of();
            return channels.stream()
                    .filter(String.class::isInstance)
                    .map(String.class::cast)
                    .filter(WORKER.asMatchPredicate())
                    .sorted()
                    .toList();
        } catch (RuntimeException unavailable) {
            // ACL 不允许发现时仍允许仅有 PUBLISH 权限的旧部署发送提示。
            return List.of();
        }
    }
}
