package com.example.voucherflow.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.sun.management.HotSpotDiagnosticMXBean;
import com.sun.management.VMOption;
import io.lettuce.core.AbstractRedisClient;
import io.lettuce.core.event.command.CommandStartedEvent;
import io.lettuce.core.protocol.AsyncCommand;
import io.lettuce.core.protocol.Command;
import io.lettuce.core.protocol.CommandType;
import io.lettuce.core.protocol.CommandWrapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentMatchers;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisServerCommands;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import tools.jackson.databind.ObjectMapper;

class ClaimLoadResourceSamplerTest {
    @Test
    void reportsOnlyTypedCompilerOptionsIncludingDisabledTiering() {
        var bean = mock(HotSpotDiagnosticMXBean.class);
        when(bean.getVMOption("TieredStopAtLevel"))
                .thenReturn(
                        new VMOption("TieredStopAtLevel", "1", false, VMOption.Origin.VM_CREATION));
        when(bean.getVMOption("TieredCompilation"))
                .thenReturn(
                        new VMOption("TieredCompilation", "false", false, VMOption.Origin.DEFAULT));
        assertThat(ClaimLoadResourceSampler.readCompilerOptions(() -> bean))
                .isEqualTo(Map.of("tieredStopAtLevel", 1, "tieredCompilation", false));
    }

    @Test
    void omitsCompilerOptionsWhenUnavailableOrMalformed() {
        assertThat(ClaimLoadResourceSampler.readCompilerOptions(() -> null)).isEmpty();
        assertThat(
                        ClaimLoadResourceSampler.readCompilerOptions(
                                () -> {
                                    throw new SecurityException("restricted");
                                }))
                .isEmpty();
        var bean = mock(HotSpotDiagnosticMXBean.class);
        when(bean.getVMOption("TieredStopAtLevel"))
                .thenReturn(new VMOption("TieredStopAtLevel", "4", false, VMOption.Origin.DEFAULT));
        when(bean.getVMOption("TieredCompilation"))
                .thenReturn(
                        new VMOption(
                                "TieredCompilation", "unknown", false, VMOption.Origin.DEFAULT))
                .thenThrow(new IllegalArgumentException("unsupported"));
        assertThat(ClaimLoadResourceSampler.readCompilerOptions(() -> bean)).isEmpty();
        assertThat(ClaimLoadResourceSampler.readCompilerOptions(() -> bean)).isEmpty();
    }

    @Test
    void normalizesCgroupVersionsAndDistinguishesZeroFromUnavailable(@TempDir Path directory)
            throws IOException {
        Path file = directory.resolve("cpu.stat");
        assertThat(ClaimLoadResourceSampler.readCpuStat(file)).isEmpty();
        Files.writeString(file, "usage_usec 123\nnr_periods 9\nnr_throttled 0\nthrottled_usec 0\n");
        assertThat(ClaimLoadResourceSampler.readCpuStat(file))
                .isEqualTo(Map.of("periods", 9L, "throttledPeriods", 0L, "throttledMicros", 0L));
        Files.writeString(file, "nr_throttled 3\nthrottled_time 7500000\n");
        assertThat(ClaimLoadResourceSampler.readCpuStat(file))
                .isEqualTo(Map.of("throttledPeriods", 3L, "throttledMicros", 7500L));
        Files.writeString(file, "nr_periods 1\nnr_throttled invalid\n");
        assertThat(ClaimLoadResourceSampler.readCpuStat(file)).isEmpty();
    }

    private ClaimLoadResourceSampler sampler(
            SimpleMeterRegistry metrics, StringRedisTemplate template, boolean enabled) {
        return new ClaimLoadResourceSampler(
                metrics,
                new ObjectMapper(),
                new DefaultListableBeanFactory().getBeanProvider(RedemptionPool.class),
                new ClaimLoadRedisCommands(),
                template,
                enabled);
    }

    @Test
    void skipsRedisTimeAndOmitsPeerClockWhenDisabled() {
        var metrics = new SimpleMeterRegistry();
        var template = mock(StringRedisTemplate.class);
        var sampler = sampler(metrics, template, false);
        try {
            assertThat(sampler.snapshot()).doesNotContainKey("peerClock");
            verifyNoInteractions(template);
        } finally {
            sampler.stop();
            metrics.close();
        }
    }

    @Test
    void bracketsOneRedisTimeInMicrosecondsWithBothLocalClocks() {
        var metrics = new SimpleMeterRegistry();
        var template = mock(StringRedisTemplate.class);
        var connection = mock(RedisConnection.class);
        var server = mock(RedisServerCommands.class);
        when(connection.serverCommands()).thenReturn(server);
        when(template.execute(ArgumentMatchers.<RedisCallback<Long>>any()))
                .thenAnswer(call -> call.<RedisCallback<Long>>getArgument(0).doInRedis(connection));
        var duringNanos = new AtomicLong();
        var duringMs = new AtomicLong();
        when(server.time(TimeUnit.MICROSECONDS))
                .thenAnswer(
                        call -> {
                            duringNanos.set(System.nanoTime());
                            duringMs.set(System.currentTimeMillis());
                            return 1_777_000_000_123_456L;
                        });
        var sampler = sampler(metrics, template, true);
        try {
            var clock = new ObjectMapper().valueToTree(sampler.snapshot()).path("peerClock");
            assertThat(duringNanos.get())
                    .isBetween(clock.path("startNanos").asLong(), clock.path("endNanos").asLong());
            assertThat(duringMs.get())
                    .isBetween(clock.path("beforeMs").asLong(), clock.path("afterMs").asLong());
            assertThat(clock.path("redisMicros").asLong()).isEqualTo(1_777_000_000_123_456L);
            assertThat(clock.path("reason").isNull()).isTrue();
            verify(server).time(TimeUnit.MICROSECONDS);
        } finally {
            sampler.stop();
            metrics.close();
        }
    }

    @Test
    void preservesResourcesOnRedisTimeFailureWithoutRetryOrErrorText() {
        var metrics = new SimpleMeterRegistry();
        var template = mock(StringRedisTemplate.class);
        when(template.execute(ArgumentMatchers.<RedisCallback<Long>>any()))
                .thenThrow(new IllegalStateException("private error"))
                .thenReturn(null)
                .thenReturn(123L);
        var sampler = sampler(metrics, template, true);
        try {
            var mapper = new ObjectMapper();
            var first = sampler.snapshot();
            assertThat(first).containsKeys("redisCommands", "pools");
            assertThat(mapper.writeValueAsString(first)).doesNotContain("private error");
            var clock = mapper.valueToTree(first).path("peerClock");
            assertThat(clock.path("reason").asString()).isEqualTo("ERROR");
            assertThat(clock.path("redisMicros").isNull()).isTrue();
            var second = mapper.valueToTree(sampler.snapshot()).path("peerClock");
            assertThat(second.path("reason").asString()).isEqualTo("NO_TIME");
            var third = mapper.valueToTree(sampler.snapshot()).path("peerClock");
            assertThat(third.path("redisMicros").asLong()).isEqualTo(123L);
            verify(template, times(3)).execute(ArgumentMatchers.<RedisCallback<Long>>any());
        } finally {
            sampler.stop();
            metrics.close();
        }
    }

    @Test
    void reportsOnlyRegisteredWorkerCountersWithoutResettingThem() {
        var metrics = new SimpleMeterRegistry();
        var sampler = sampler(metrics, mock(StringRedisTemplate.class), false);
        try {
            metrics.counter("vf.claim.inbox.worker.unknown").increment();
            assertThat(sampler.snapshot()).doesNotContainKey("inboxWorker");
            var rows = metrics.counter("vf.claim.inbox.worker.hint.rows");
            metrics.counter("vf.claim.inbox.worker.scan.empty");
            rows.increment(3);
            assertThat(sampler.snapshot())
                    .containsEntry("inboxWorker", Map.of("hint.rows", 3L, "scan.empty", 0L));
            rows.increment();
            assertThat(sampler.snapshot())
                    .containsEntry("inboxWorker", Map.of("hint.rows", 4L, "scan.empty", 0L));
        } finally {
            sampler.stop();
            metrics.close();
        }
    }

    @Test
    void aggregatesGcPausesAcrossCausesOnlyWhenObserved() {
        var metrics = new SimpleMeterRegistry();
        var sampler = sampler(metrics, mock(StringRedisTemplate.class), false);
        try {
            assertThat(sampler.snapshot()).doesNotContainKey("gcPause");
            metrics.timer("jvm.gc.pause", "cause", "first").record(7, TimeUnit.MILLISECONDS);
            metrics.timer("jvm.gc.pause", "cause", "second").record(3, TimeUnit.MILLISECONDS);
            assertThat(sampler.snapshot())
                    .containsEntry("gcPause", Map.of("count", 2L, "totalMs", 10.0));
        } finally {
            sampler.stop();
            metrics.close();
        }
    }

    @Test
    void registersBeforeFirstLettuceConnectionWithoutReplacingTheFactory() {
        var redis = new ClaimLoadRedisCommands();
        var factory = mock(LettuceConnectionFactory.class);
        var client = mock(AbstractRedisClient.class);
        when(factory.isRunning()).thenReturn(true);
        when(factory.getRequiredNativeClient()).thenReturn(client);
        assertThat(redis.postProcessAfterInitialization(factory, "redis")).isSameAs(factory);
        verify(client).addListener(redis);
    }

    @Test
    void countsWrappedRedisCommandsAndCancelledFuturesWithoutRetainingValuesOrFailures() {
        var clock = new AtomicLong();
        var redis = new ClaimLoadRedisCommands(clock::get);
        var read = new AsyncCommand<>(new Command<>(CommandType.HGETALL, null));
        var write = new AsyncCommand<>(new Command<>(CommandType.HSET, null));
        var exists = new AsyncCommand<>(new Command<>(CommandType.EXISTS, null));
        redis.commandStarted(new CommandStartedEvent(new CommandWrapper<>(read), 0));
        redis.commandStarted(new CommandStartedEvent(write, 0));
        redis.commandStarted(new CommandStartedEvent(new Command<>(CommandType.PING, null), 0));
        clock.set(100_000_000L);
        read.complete("private result");
        var first = redis.snapshot();
        assertThat(first.untracked()).isOne();
        assertThat(first.peakInFlight()).isEqualTo(2);
        assertThat(first.inFlight()).isOne();
        assertThat(first.over100Ms()).isZero();
        assertThat(first.completed()).isOne();
        clock.set(101_000_000L);
        write.completeExceptionally(new IllegalStateException("private error"));
        redis.commandStarted(new CommandStartedEvent(exists, 0));
        exists.cancel(false);
        var second = redis.snapshot();
        assertThat(second.inFlight()).isZero();
        assertThat(second.peakInFlight()).isOne();
        assertThat(second.completed()).isEqualTo(3);
        assertThat(second.started()).isEqualTo(3);
        assertThat(second.failed()).isEqualTo(2);
        assertThat(second.cancelled()).isOne();
        assertThat(second.over100Ms()).isOne();
        assertThat(second.totalMs()).isEqualTo(201.0);
        assertThat(second.byType().get("HSET").failed()).isOne();
        assertThat(new ObjectMapper().writeValueAsString(second))
                .contains("HGETALL")
                .doesNotContain("private");
        assertThat(redis.snapshot().peakInFlight()).isZero();
    }
}
