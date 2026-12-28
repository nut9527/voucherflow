package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.example.voucherflow.queue.ClaimDecisions.Result;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.json.JsonMapper;

@Testcontainers
class ClaimStatusCacheIT {
    @Container
    static final GenericContainer<?> container =
            new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);

    private static LettuceConnectionFactory connections;
    private static StringRedisTemplate redis;
    private static ClaimStatusCache cache;
    private static final long OWNER = 123;
    private static final Supplier<Optional<Result>> NO_QUERY =
            () -> {
                throw new AssertionError("unexpected origin query");
            };

    @BeforeAll
    static void connect() {
        connections =
                new LettuceConnectionFactory(container.getHost(), container.getMappedPort(6379));
        connections.afterPropertiesSet();
        connections.start();
        redis = new StringRedisTemplate(connections);
        cache =
                new ClaimStatusCache(
                        redis, JsonMapper.builder().build(), new SimpleMeterRegistry(), true, 2);
    }

    @AfterAll
    static void close() {
        connections.destroy();
    }

    @Test
    void onlySignedOwnerReadsPendingAndLateUpdatesCannotReplaceCommittedResult() {
        var id = UUID.randomUUID();
        Result pending = cache.lookup(id, OWNER, true, Optional::empty).orElseThrow();
        assertThat(pending.status()).isEqualTo("QUEUED");
        assertThat(cache.lookup(id, OWNER, true, NO_QUERY)).contains(pending);
        assertThat(cache.lookup(id, OWNER, false, Optional::empty)).isEmpty();

        var issued = new Result(id.toString(), "FULFILLED", "10", "22", null);
        cache.publish(OWNER, issued);
        cache.publish(OWNER, pending);
        cache.publish(OWNER, new Result(id.toString(), "PROCESSING", "10", null, null));
        assertThat(cache.lookup(id, OWNER, false, NO_QUERY)).contains(issued);
        assertThat(cache.lookup(id, OWNER + 1, false, Optional::empty)).isEmpty();
        redis.delete("vf:claim:status:v1:" + OWNER + ":" + id);
        assertThat(cache.lookup(id, OWNER, false, () -> Optional.of(issued))).contains(issued);
        assertThat(cache.lookup(id, OWNER, false, NO_QUERY)).contains(issued);
    }

    @Test
    void publishesBatchToEachOwnerWithoutOverwritingExistingTerminalResult() {
        var first = UUID.randomUUID();
        var second = UUID.randomUUID();
        var existing = UUID.randomUUID();
        var firstResult = new Result(first.toString(), "FULFILLED", "10", "20", null);
        var secondResult = new Result(second.toString(), "FULFILLED", "11", "21", null);
        var existingResult = new Result(existing.toString(), "FULFILLED", "12", "22", null);
        cache.lookup(first, OWNER, true, Optional::empty);
        cache.publish(OWNER, existingResult);

        cache.publishBatch(
                List.of(
                        new ClaimStatusCache.OwnedResult(OWNER, firstResult),
                        new ClaimStatusCache.OwnedResult(OWNER + 1, secondResult),
                        new ClaimStatusCache.OwnedResult(
                                OWNER,
                                new Result(existing.toString(), "FULFILLED", "99", "100", null))));

        assertThat(cache.lookup(first, OWNER, false, NO_QUERY)).contains(firstResult);
        assertThat(cache.lookup(second, OWNER + 1, false, NO_QUERY)).contains(secondResult);
        assertThat(cache.lookup(existing, OWNER, false, NO_QUERY)).contains(existingResult);
        assertThat(cache.lookup(second, OWNER, false, Optional::empty)).isEmpty();
    }

    @Test
    void missedCommitPublicationAndSupplierCompletionRecoverAfterTransientEntriesExpire() {
        var local = UUID.randomUUID();
        var supplier = UUID.randomUUID();
        var processing = new Result(supplier.toString(), "PROCESSING", "80", null, null);
        var fulfilled = new Result(local.toString(), "FULFILLED", "70", "71", null);
        var failed = new Result(supplier.toString(), "FAILED", "80", null, null);
        cache.lookup(local, OWNER, true, Optional::empty);
        assertThat(cache.lookup(supplier, OWNER, false, () -> Optional.of(processing)))
                .contains(processing);
        assertThat(cache.lookup(supplier, OWNER, false, NO_QUERY)).contains(processing);
        await().atMost(Duration.ofSeconds(5))
                .untilAsserted(
                        () -> {
                            assertThat(
                                            cache.lookup(
                                                    local,
                                                    OWNER,
                                                    true,
                                                    () -> Optional.of(fulfilled)))
                                    .contains(fulfilled);
                            assertThat(
                                            cache.lookup(
                                                    supplier,
                                                    OWNER,
                                                    false,
                                                    () -> Optional.of(failed)))
                                    .contains(failed);
                        });
    }

    @Test
    void evictionDuringAnOldReadCannotRecreateAPendingEntryAfterTerminalWasSeen() {
        var id = UUID.randomUUID();
        var issued = new Result(id.toString(), "FULFILLED", "90", "91", null);
        cache.lookup(
                id,
                OWNER,
                true,
                () -> {
                    cache.publish(OWNER, issued);
                    assertThat(cache.lookup(id, OWNER, false, NO_QUERY)).contains(issued);
                    redis.delete("vf:claim:status:v1:" + OWNER + ":" + id);
                    return Optional.empty();
                });
        assertThat(cache.lookup(id, OWNER, true, () -> Optional.of(issued))).contains(issued);
    }

    @Test
    void redisOutageStillReadsDurableResult() {
        var id = UUID.randomUUID();
        var issued = new Result(id.toString(), "FULFILLED", "10", "22", null);
        var offline = mock(StringRedisTemplate.class);
        when(offline.execute(
                        org.mockito.ArgumentMatchers.any(
                                org.springframework.data.redis.core.script.RedisScript.class),
                        org.mockito.ArgumentMatchers.anyList(),
                        org.mockito.ArgumentMatchers.any(Object[].class)))
                .thenThrow(new DataAccessResourceFailureException("offline"));
        var reader =
                new ClaimStatusCache(
                        offline, JsonMapper.builder().build(), new SimpleMeterRegistry(), true, 1);
        assertThat(reader.lookup(id, OWNER, false, () -> Optional.of(issued))).contains(issued);
    }
}
