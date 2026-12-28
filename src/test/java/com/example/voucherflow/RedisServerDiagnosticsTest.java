package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.SocketTimeoutException;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.dao.QueryTimeoutException;

class RedisServerDiagnosticsTest {
    @Test
    void exposesOnlyNumericCountersAndDoesNotInventMissingCommands() {
        var info = new Properties();
        info.setProperty("total_commands_processed", "6000000000");
        info.setProperty("rejected_connections", "0");
        info.setProperty("used_cpu_user", "13.6500");
        info.setProperty(
                "cmdstat_hset",
                "calls=30,usec=150,usec_per_call=5.00,rejected_calls=1,failed_calls=0,private=x");
        info.setProperty("cmdstat_private", "calls=1234");
        info.setProperty("config_file", "private");
        try (var sampler = new RedisServerDiagnostics(() -> info)) {
            sampler.sample();
            var result = sampler.finish();
            assertThat(result).containsEntry("failures", 0).containsEntry("timeouts", 0);
            var first = (Map<?, ?>) ((List<?>) result.get("samples")).getFirst();
            assertThat(first.get("server"))
                    .isEqualTo(
                            Map.of(
                                    "total_commands_processed",
                                    6000000000L,
                                    "rejected_connections",
                                    0L,
                                    "used_cpu_user",
                                    13.65));
            assertThat(first.get("commands"))
                    .isEqualTo(
                            Map.of(
                                    "hset",
                                    Map.of(
                                            "calls",
                                            30L,
                                            "usec",
                                            150L,
                                            "rejected_calls",
                                            1L,
                                            "failed_calls",
                                            0L)));
            assertThat((long) first.get("driverStartEpochMs")).isPositive();
            assertThat((double) first.get("durationMs")).isNotNegative();
            assertThat((double) first.get("sampleCostMs"))
                    .isGreaterThanOrEqualTo((double) first.get("durationMs"));
            assertThat(result.toString()).doesNotContain("private");
        }
    }

    @Test
    void separatesTimeoutsFromOtherFailuresAndResumesWithoutLeakingValues() {
        var n = new AtomicInteger();
        var info = new Properties();
        info.setProperty("total_commands_processed", "99");
        try (var sampler =
                new RedisServerDiagnostics(
                        () ->
                                switch (n.getAndIncrement()) {
                                    case 0 -> throw new QueryTimeoutException("private address");
                                    case 1 ->
                                            throw new IllegalStateException(
                                                    new SocketTimeoutException("private"));
                                    case 2 -> null;
                                    case 3 ->
                                            throw new IllegalArgumentException(
                                                    "private configuration");
                                    default -> info;
                                })) {
            for (int i = 0; i < 5; i++) sampler.sample();
            var result = sampler.finish();
            assertThat(result).containsEntry("failures", 4).containsEntry("timeouts", 2);
            assertThat(result.toString()).doesNotContain("private");
            var samples = (List<?>) result.get("samples");
            assertThat(samples).hasSize(5);
            assertThat(((Map<?, ?>) samples.getFirst()).get("server")).isNull();
            assertThat(((Map<?, ?>) samples.getLast()).get("server"))
                    .isEqualTo(Map.of("total_commands_processed", 99L));
        }
    }
}
