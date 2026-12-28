package com.example.voucherflow.identity;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import io.lettuce.core.RedisClient;
import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.RedisSerializer;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.session.data.redis.RedisSessionRepository;
import org.testcontainers.containers.GenericContainer;

/** 单独运行的计时实验。仅操作本测试创建的 Redis，绝不读取外部 Redis 地址。 */
class StoreSessionStallCheck {
    private static final int READERS = 12;

    @Test
    void compareSessionLookupDuringRedisPause() throws Exception {
        try (var redis =
                new GenericContainer<>("redis:7.4.2-alpine")
                        .withExposedPorts(6379)
                        .withCommand("redis-server", "--appendonly", "yes", "--hz", "100")) {
            redis.start();
            var client =
                    LettuceClientConfiguration.builder()
                            .commandTimeout(Duration.ofMillis(300))
                            .shutdownTimeout(Duration.ZERO)
                            .build();
            var connections =
                    new LettuceConnectionFactory(
                            new RedisStandaloneConfiguration(
                                    redis.getHost(), redis.getMappedPort(6379)),
                            client);
            connections.afterPropertiesSet();
            connections.start();
            var clientFactory = (RedisClient) connections.getRequiredNativeClient();
            try (var control = clientFactory.connect()) {
                var template = new RedisTemplate<String, Object>();
                template.setConnectionFactory(connections);
                template.setKeySerializer(RedisSerializer.string());
                template.setHashKeySerializer(RedisSerializer.string());
                template.afterPropertiesSet();
                var delegate = spy(new RedisSessionRepository(template));
                delegate.setRedisKeyNamespace(RedisSessionConfiguration.NAMESPACE);
                var repository = AccessTimeSessionRepository.wrap(delegate);
                var ids = new ArrayList<String>();
                for (int i = 0; i < READERS; i++) {
                    var session = repository.createSession();
                    session.setAttribute("owner", i);
                    repository.save(session);
                    ids.add(session.getId());
                }
                for (int round = 1; round <= 3; round++) {
                    for (boolean recovery : new boolean[] {false, true}) {
                        var filter = new InboxSession();
                        filter.requestReuse = recovery;
                        filter.role = "store";
                        var ready = new CountDownLatch(READERS);
                        var start = new CountDownLatch(1);
                        var verified = new AtomicInteger();
                        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
                            var jobs = new ArrayList<Future<?>>();
                            for (int i = 0; i < READERS; i++) {
                                int owner = i;
                                jobs.add(
                                        pool.submit(
                                                () -> {
                                                    var req =
                                                            new MockHttpServletRequest(
                                                                    "GET", "/api/me/vouchers/7");
                                                    filter.doFilter(
                                                            req,
                                                            new MockHttpServletResponse(),
                                                            (request, response) -> {
                                                                // 两组都先读取一次，预热客户端并确认前一次暂停已结束。
                                                                assertThat(
                                                                                repository.findById(
                                                                                        ids.get(
                                                                                                owner)))
                                                                        .isNotNull();
                                                            });
                                                    ready.countDown();
                                                    assertThat(start.await(5, TimeUnit.SECONDS))
                                                            .isTrue();
                                                    try {
                                                        filter.doFilter(
                                                                req,
                                                                new MockHttpServletResponse(),
                                                                (request, response) -> {
                                                                    var session =
                                                                            repository.findById(
                                                                                    ids.get(owner));
                                                                    assertThat(
                                                                                    session
                                                                                            .<Integer>
                                                                                                    getAttribute(
                                                                                                            "owner"))
                                                                            .isEqualTo(owner);
                                                                    verified.incrementAndGet();
                                                                });
                                                    } catch (QueryTimeoutException expected) {
                                                        // 不在测试层补发，按原计划人数汇总。
                                                    }
                                                    return null;
                                                }));
                            }
                            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
                            clearInvocations(delegate);
                            String pause = control.sync().clientPause(420);
                            start.countDown();
                            assertThat(pause).isEqualTo("OK");
                            for (var job : jobs) job.get(5, TimeUnit.SECONDS);
                            for (var id : ids)
                                verify(delegate, times(recovery ? 2 : 1)).findById(id);
                        }
                        System.out.printf(
                                "STORE_SESSION_STALL round=%d recovery=%s verified=%d planned=%d%n",
                                round, recovery, verified.get(), READERS);
                        assertThat(verified.get()).isEqualTo(recovery ? READERS : 0);
                    }
                }
            } finally {
                connections.destroy();
            }
        }
    }
}
