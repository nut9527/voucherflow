package vfload;

import io.lettuce.core.api.async.RedisAsyncCommands;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.RedisOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.session.data.redis.RedisSessionRepository;
import org.springframework.session.data.redis.config.annotation.SpringSessionRedisConnectionFactory;

/**
 * Only imported by the benchmark hot API. Redis data, client settings and command sampling stay
 * shared.
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "voucherflow.session-store", havingValue = "redis")
public class IsolatedSessionRedis {
    // Keep Boot's normal Redis factory and templates. Only Spring Session asks for this qualifier.
    @Bean(defaultCandidate = false)
    @SpringSessionRedisConnectionFactory
    @ConditionalOnProperty(name = "voucherflow.load.isolated-session-redis", havingValue = "true")
    LettuceConnectionFactory isolatedSessionConnectionFactory(
            LettuceConnectionFactory business,
            @Value("${spring.threads.virtual.enabled:false}") boolean virtualThreads) {
        if (business.isClusterAware()
                || business.isRedisSentinelAware()
                || !business.getShareNativeConnection()) {
            throw new IllegalStateException(
                    "Session connection experiment requires standalone shared Lettuce");
        }
        var sessions =
                new LettuceConnectionFactory(
                        business.getStandaloneConfiguration(), business.getClientConfiguration());
        sessions.setValidateConnection(business.getValidateConnection());
        sessions.setConvertPipelineAndTxResults(business.getConvertPipelineAndTxResults());
        if (virtualThreads) {
            var executor = new SimpleAsyncTaskExecutor("redis-");
            executor.setVirtualThreads(true);
            sessions.setExecutor(executor);
        }
        return sessions;
    }

    @Bean
    SmartInitializingSingleton verifySessionConnection(
            StringRedisTemplate business,
            RedisSessionRepository repository,
            @Value("${voucherflow.load.isolated-session-redis:false}") boolean isolated) {
        return () -> {
            // Verify the actual template after session instrumentation, before warmup. Never log
            // client IDs.
            var sessions = repository.getSessionRedisOperations();
            long businessId = clientId(business);
            long sessionId = clientId(sessions);
            if ((businessId != sessionId) != isolated
                    || businessId != clientId(business)
                    || sessionId != clientId(sessions))
                throw new IllegalStateException(
                        "Redis session connection mode or reuse did not match the experiment");
            LoggerFactory.getLogger(IsolatedSessionRedis.class)
                    .info("VF_SESSION_REDIS {}", isolated ? "ISOLATED" : "SHARED");
        };
    }

    private static long clientId(RedisOperations<?, ?> template) {
        return template.execute(
                (RedisCallback<Long>)
                        connection -> {
                            var commands =
                                    (RedisAsyncCommands<?, ?>) connection.getNativeConnection();
                            return commands.getStatefulConnection().sync().clientId();
                        });
    }
}
