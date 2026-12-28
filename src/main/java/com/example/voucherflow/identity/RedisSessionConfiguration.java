package com.example.voucherflow.identity;

import com.example.voucherflow.protection.SqlAdmissionProperties;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.session.SessionRepository;
import org.springframework.session.data.redis.RedisSessionRepository;
import org.springframework.session.data.redis.config.annotation.web.http.EnableRedisHttpSession;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "voucherflow.session-store", havingValue = "redis")
@EnableRedisHttpSession(redisNamespace = RedisSessionConfiguration.NAMESPACE)
class RedisSessionConfiguration {
    static final String NAMESPACE = "vf:session";
    private static final String EARLY =
            "(${voucherflow.messaging.inbox-producer-enabled:false} and "
                    + "${voucherflow.redis-inbox-early-touch:true})";

    @Bean
    // Result-only nodes never produce inbox rows, but still run the session filter on each GET
    // dispatch.
    @ConditionalOnExpression(
            EARLY
                    + " or ('${voucherflow.runtime.role:store}' == 'result' and "
                    + "${voucherflow.redis-session-request-reuse:false})")
    InboxSession inboxSession(
            @Value("${voucherflow.hot-claim-concurrency:0}") int limit,
            SqlAdmissionProperties config,
            MeterRegistry metrics) {
        var session = new InboxSession();
        if (config.mode() == SqlAdmissionProperties.Mode.ENFORCE)
            session.limitClaims(limit, metrics);
        return session;
    }

    @Bean
    @Primary
    @ConditionalOnExpression("${voucherflow.redis-session-atomic-touch:false} or " + EARLY)
    // 过滤器按 SessionRepository<S> 选择仓库，通配符返回类型会让它继续注入原仓库。
    SessionRepository<AccessTimeSessionRepository.Tracked> accessTimeSessionRepository(
            RedisSessionRepository repository,
            @Value("${voucherflow.redis-session-atomic-touch:false}") boolean atomicTouch) {
        return AccessTimeSessionRepository.wrap(repository, atomicTouch);
    }
}
