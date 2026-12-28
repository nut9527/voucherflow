package com.example.voucherflow;

import io.lettuce.core.RedisCommandTimeoutException;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;

/** 只读隔离测试实例的累计计数，含同一实例全部客户端和 Lua 内部调用。 */
final class RedisServerDiagnostics implements AutoCloseable {
    private static final List<String> COUNTERS =
            List.of(
                    "server_time_usec",
                    "connected_clients",
                    "blocked_clients",
                    "maxclients",
                    "total_connections_received",
                    "rejected_connections",
                    "total_commands_processed",
                    "total_error_replies",
                    "evicted_keys",
                    "expired_keys",
                    "used_memory",
                    "used_memory_rss",
                    "latest_fork_usec",
                    "total_forks",
                    "aof_rewrite_in_progress",
                    "aof_rewrites",
                    "aof_delayed_fsync",
                    "aof_pending_bio_fsync",
                    "aof_current_size",
                    "aof_base_size",
                    "rdb_bgsave_in_progress",
                    "rdb_saves",
                    "eventloop_cycles",
                    "eventloop_duration_sum",
                    "eventloop_duration_cmd_sum");
    private static final List<String> CPU_SECONDS =
            List.of(
                    "used_cpu_user",
                    "used_cpu_sys",
                    "used_cpu_user_main_thread",
                    "used_cpu_sys_main_thread");
    private static final List<String> COMMANDS =
            List.of(
                    "exists",
                    "hgetall",
                    "hget",
                    "hexists",
                    "hset",
                    "hmset",
                    "expire",
                    "pexpire",
                    "expireat",
                    "pexpireat",
                    "pexpiretime",
                    "eval",
                    "evalsha",
                    "get",
                    "set",
                    "info",
                    "time");
    private static final Set<String> COMMAND_COUNTERS =
            Set.of("calls", "usec", "rejected_calls", "failed_calls");

    private final ScheduledExecutorService sampler =
            Executors.newSingleThreadScheduledExecutor(
                    Thread.ofPlatform().daemon().name("vf-load-redis-info").factory());
    private final Supplier<Properties> readInfo;
    private final List<Map<String, Object>> samples = new ArrayList<>();
    private int failures;
    private int timeouts;

    RedisServerDiagnostics(Supplier<Properties> readInfo) {
        this.readInfo = readInfo;
    }

    static RedisServerDiagnostics start(StringRedisTemplate redis) {
        var diagnostics =
                new RedisServerDiagnostics(
                        () ->
                                redis.execute(
                                        (RedisCallback<Properties>)
                                                connection ->
                                                        connection.serverCommands().info("all")));
        // 半秒错峰，避免与轮次起点和每秒的 Redis TIME 校时同时提交。
        diagnostics.sampler.scheduleAtFixedRate(
                diagnostics::sample, 500, 1000, TimeUnit.MILLISECONDS);
        return diagnostics;
    }

    void sample() {
        var tick = new LinkedHashMap<String, Object>();
        tick.put("driverStartEpochMs", System.currentTimeMillis());
        long start = System.nanoTime();
        try {
            Properties info = readInfo.get();
            tick.put("durationMs", (System.nanoTime() - start) / 1_000_000.0);
            if (info == null || info.getProperty("total_commands_processed") == null) {
                throw new IllegalStateException("Missing Redis command counters");
            }
            // 仅导出白名单数字。INFO 可能含主机信息，异常文本也可能含地址。
            var server = new LinkedHashMap<String, Number>();
            for (String key : COUNTERS) {
                if (info.getProperty(key) != null)
                    server.put(key, Long.parseLong(info.getProperty(key)));
            }
            for (String key : CPU_SECONDS) {
                if (info.getProperty(key) != null)
                    server.put(key, Double.parseDouble(info.getProperty(key)));
            }
            var commands = new LinkedHashMap<String, Map<String, Long>>();
            for (String name : COMMANDS) {
                String raw = info.getProperty("cmdstat_" + name);
                if (raw == null) continue;
                var counters = new LinkedHashMap<String, Long>();
                for (String pair : raw.split(",")) {
                    int delimiter = pair.indexOf('=');
                    if (delimiter <= 0) continue;
                    String key = pair.substring(0, delimiter);
                    if (COMMAND_COUNTERS.contains(key))
                        counters.put(key, Long.parseLong(pair.substring(delimiter + 1)));
                }
                if (!counters.isEmpty()) commands.put(name, counters);
            }
            tick.put("server", server);
            tick.put("commands", commands);
        } catch (RuntimeException ex) {
            failures++;
            boolean timeout = isTimeout(ex);
            if (timeout) timeouts++;
            tick.put("timeout", timeout);
            tick.put("error", ex.getClass().getSimpleName());
        }
        double costMs = (System.nanoTime() - start) / 1_000_000.0;
        tick.putIfAbsent("durationMs", costMs);
        tick.put("sampleCostMs", costMs);
        samples.add(tick);
    }

    private static boolean isTimeout(Throwable error) {
        for (int depth = 0; depth < 10 && error != null; depth++, error = error.getCause()) {
            if (error instanceof QueryTimeoutException
                    || error instanceof RedisCommandTimeoutException
                    || error instanceof TimeoutException
                    || error instanceof SocketTimeoutException) return true;
        }
        return false;
    }

    Map<String, Object> finish() {
        close();
        return Map.of("samples", List.copyOf(samples), "failures", failures, "timeouts", timeouts);
    }

    @Override
    public void close() {
        sampler.close();
    }
}
