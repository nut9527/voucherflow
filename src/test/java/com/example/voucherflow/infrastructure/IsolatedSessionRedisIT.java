package com.example.voucherflow.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.data.redis.autoconfigure.DataRedisAutoConfiguration;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.session.Session;
import org.springframework.session.SessionRepository;
import org.springframework.session.data.redis.RedisSessionRepository;
import org.springframework.session.data.redis.config.annotation.web.http.EnableRedisHttpSession;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import vfload.InboxTimingProbe;
import vfload.IsolatedSessionRedis;

@Testcontainers
class IsolatedSessionRedisIT {
    @Container
    static final GenericContainer<?> redis =
            new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);

    @TestConfiguration(proxyBeanMethods = false)
    @EnableRedisHttpSession(redisNamespace = "vf:session")
    static class SessionConfig {
        @Bean
        static BeanPostProcessor sessionTiming() {
            return InboxTimingProbe.inboxSessionTiming();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void checksNativeConnectionReuseAndSamplesBothTemplates(boolean isolated) {
        var environment =
                new MockEnvironment()
                        .withProperty("spring.data.redis.host", redis.getHost())
                        .withProperty(
                                "spring.data.redis.port", redis.getMappedPort(6379).toString())
                        .withProperty("spring.data.redis.database", "2")
                        .withProperty("spring.data.redis.timeout", "1250ms")
                        .withProperty("spring.threads.virtual.enabled", "true")
                        .withProperty("voucherflow.session-store", "redis")
                        .withProperty("voucherflow.load.resource-sampling", "true");
        if (isolated) environment.setProperty("voucherflow.load.isolated-session-redis", "true");
        try (var context = new AnnotationConfigApplicationContext()) {
            context.setEnvironment(environment);
            context.register(
                    SessionConfig.class,
                    IsolatedSessionRedis.class,
                    ClaimLoadRedisCommands.class,
                    DataRedisAutoConfiguration.class);
            context.refresh(); // The startup verifier compares two CLIENT ID reads per real
            // template.

            var business = context.getBean(StringRedisTemplate.class);
            var main = (LettuceConnectionFactory) business.getRequiredConnectionFactory();
            assertThat(context.getBeansOfType(LettuceConnectionFactory.class))
                    .hasSize(isolated ? 2 : 1);
            assertThat(main.getDatabase()).isEqualTo(2);
            assertThat(main.getClientConfiguration().getCommandTimeout())
                    .isEqualTo(Duration.ofMillis(1250));
            if (isolated) {
                var sessions =
                        context.getBean(
                                "isolatedSessionConnectionFactory", LettuceConnectionFactory.class);
                assertThat(sessions).isNotSameAs(main);
                assertThat(sessions.getClientConfiguration())
                        .isSameAs(main.getClientConfiguration());
                assertThat(sessions.getDatabase()).isEqualTo(main.getDatabase());
            }

            var sampler = context.getBean(ClaimLoadRedisCommands.class);
            SessionRepository<?> repository = context.getBean(RedisSessionRepository.class);
            long beforeSave = sampler.snapshot().started();
            String id = save(repository);
            long afterSave = sampler.snapshot().started();
            assertThat(afterSave).isGreaterThan(beforeSave);
            assertThat(business.hasKey("vf:session:sessions:" + id)).isTrue();
            assertThat(sampler.snapshot().started()).isGreaterThan(afterSave);
            repository.deleteById(id);
            assertThat(business.hasKey("vf:session:sessions:" + id)).isFalse();
        }
    }

    private static <S extends Session> String save(SessionRepository<S> repository) {
        S session = repository.createSession();
        session.setAttribute("owner", 42L);
        repository.save(session);
        return session.getId();
    }
}
