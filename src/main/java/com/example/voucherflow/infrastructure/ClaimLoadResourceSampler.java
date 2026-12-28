package com.example.voucherflow.infrastructure;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.LongTaskTimer;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.ObjectWriter;
import tools.jackson.databind.SerializationFeature;

/** 压测进程每秒采集一次本机指标。计时器保持累计值，未注册的指标留空。 */
@Component
@ConditionalOnProperty(name = "voucherflow.load.resource-sampling", havingValue = "true")
final class ClaimLoadResourceSampler {
    private static final Logger log = LoggerFactory.getLogger(ClaimLoadResourceSampler.class);
    private static final List<String> WORKER_COUNTERS =
            List.of(
                    "received",
                    "queued",
                    "dequeued",
                    "scans",
                    "scanned",
                    "hint.empty",
                    "hint.batches",
                    "hint.rows",
                    "scan.empty",
                    "scan.batches",
                    "scan.rows",
                    "misses",
                    "full",
                    "directed",
                    "broadcast",
                    "errors");
    private final MeterRegistry metrics;
    private final ClaimLoadRedisCommands redis;
    private final StringRedisTemplate clockRedis;
    private final ObjectWriter json;
    private final ScheduledExecutorService sampler =
            Executors.newSingleThreadScheduledExecutor(
                    Thread.ofPlatform().daemon().name("vf-load-resources").factory());
    private final Path cpuStat = cpuStatPath();
    private final Map<String, Object> compilerOptions =
            readCompilerOptions(
                    () ->
                            ManagementFactory.getPlatformMXBean(
                                    com.sun.management.HotSpotDiagnosticMXBean.class));
    private long nextSampleNanos;

    ClaimLoadResourceSampler(
            MeterRegistry metrics,
            ObjectMapper mapper,
            ObjectProvider<RedemptionPool> pools,
            ClaimLoadRedisCommands redis,
            StringRedisTemplate template,
            @Value("${voucherflow.load.peer-clock:false}") boolean peerClockEnabled) {
        this.metrics = metrics;
        this.redis = redis;
        this.clockRedis = peerClockEnabled ? template : null;
        json = mapper.writer().without(SerializationFeature.INDENT_OUTPUT);
        pools.ifAvailable(pool -> pool.observeRedemptions(metrics));
    }

    @EventListener(ApplicationReadyEvent.class)
    void start() {
        nextSampleNanos = System.nanoTime();
        sampler.scheduleAtFixedRate(this::sample, 0, 1, TimeUnit.SECONDS);
    }

    private void sample() {
        long started = System.nanoTime();
        long delay = Math.max(0, started - nextSampleNanos);
        nextSampleNanos += TimeUnit.SECONDS.toNanos(1);
        try {
            long now = System.currentTimeMillis();
            var sample = snapshot();
            sample.put("monotonicNanos", started);
            sample.put("sampleDelayMs", delay / 1_000_000.0);
            sample.put("snapshotCostMs", (System.nanoTime() - started) / 1_000_000.0);
            log.info("VF_LOAD_RESOURCES {} {}", now, json.writeValueAsString(sample));
        } catch (RuntimeException ex) {
            // 单次采样失败不能取消后续采样。
            log.warn("Load resource sample unavailable: {}", ex.getClass().getSimpleName());
        }
    }

    Map<String, Object> snapshot() {
        var sample = new LinkedHashMap<String, Object>();
        var gc =
                ManagementFactory.getGarbageCollectorMXBeans().stream()
                        .mapToLong(GarbageCollectorMXBean::getCollectionTime)
                        .filter(value -> value >= 0)
                        .reduce(Long::sum);
        gc.ifPresent(ms -> sample.put("gcMs", ms));
        // Micrometer 根据 JVM 的 GC 通知分组，累加所有原因，避免将并发收集时间当作停顿。
        var pauses = metrics.find("jvm.gc.pause").timers();
        if (!pauses.isEmpty()) {
            sample.put(
                    "gcPause",
                    Map.of(
                            "count", pauses.stream().mapToLong(Timer::count).sum(),
                            "totalMs",
                                    pauses.stream()
                                            .mapToDouble(t -> t.totalTime(TimeUnit.MILLISECONDS))
                                            .sum()));
        }
        if (ManagementFactory.getOperatingSystemMXBean()
                instanceof com.sun.management.OperatingSystemMXBean os) {
            long cpuTime = os.getProcessCpuTime();
            if (cpuTime >= 0) sample.put("processCpuMs", cpuTime / 1_000_000.0);
        }
        if (cpuStat != null) {
            var cpu = readCpuStat(cpuStat);
            if (!cpu.isEmpty()) sample.put("cgroupCpu", cpu);
        }
        var jit = ManagementFactory.getCompilationMXBean();
        if (jit != null && jit.isCompilationTimeMonitoringSupported()) {
            sample.put("jitMs", jit.getTotalCompilationTime());
        }
        sample.putAll(compilerOptions);

        var requests = metrics.find("http.server.requests.active").longTaskTimers();
        if (!requests.isEmpty()) {
            sample.put("httpActive", requests.stream().mapToInt(LongTaskTimer::activeTasks).sum());
        }
        var busy = metrics.find("tomcat.threads.busy").gauges();
        if (!busy.isEmpty())
            gauge(sample, "httpBusy", busy.stream().mapToDouble(Gauge::value).sum());
        var depth = metrics.find("vf.claim.inbox.admission.queue.depth").gauge();
        if (depth != null) gauge(sample, "inboxDepth", depth.value());
        timer(sample, "inboxQueue", metrics.find("vf.claim.inbox.admission.queue.time").timer());
        timer(sample, "inboxCommit", metrics.find("vf.claim.inbox.admission.commit.time").timer());
        timer(sample, "redisAdmission", metrics.find("vf.claim.queue.admission.time").timer());
        sample.put("redisCommands", redis.snapshot());

        var worker = new LinkedHashMap<String, Long>();
        for (String name : WORKER_COUNTERS) {
            var counter = metrics.find("vf.claim.inbox.worker." + name).counter();
            if (counter == null) continue;
            double count = counter.count();
            if (Double.isFinite(count) && count >= 0) worker.put(name, (long) count);
        }
        if (!worker.isEmpty()) sample.put("inboxWorker", worker);

        var pools = new LinkedHashMap<String, Object>();
        for (var active : metrics.find("hikaricp.connections.active").gauges()) {
            String pool = active.getId().getTag("pool");
            if (pool == null) continue;
            var values = new LinkedHashMap<String, Object>();
            gauge(values, "active", active.value());
            var pending = metrics.find("hikaricp.connections.pending").tag("pool", pool).gauge();
            if (pending != null) gauge(values, "pending", pending.value());
            timer(
                    values,
                    "acquire",
                    metrics.find("hikaricp.connections.acquire").tag("pool", pool).timer());
            pools.put(pool, values);
        }
        sample.put("pools", pools);
        if (clockRedis != null) sample.put("peerClock", readPeerClock());
        return sample;
    }

    enum ClockFailure {
        NO_TIME,
        ERROR
    }

    record PeerClock(
            long startNanos,
            long endNanos,
            long beforeMs,
            long afterMs,
            Long redisMicros,
            ClockFailure reason) {}

    private PeerClock readPeerClock() {
        Long micros = null;
        boolean failed = false;
        long startNanos = System.nanoTime();
        long beforeMs = System.currentTimeMillis();
        try {
            micros =
                    clockRedis.execute(
                            (RedisCallback<Long>)
                                    connection ->
                                            connection
                                                    .serverCommands()
                                                    .time(TimeUnit.MICROSECONDS));
        } catch (RuntimeException unavailable) {
            // 只记录失败类型，保留本轮资源指标，不重试。
            failed = true;
        }
        long afterMs = System.currentTimeMillis();
        long endNanos = System.nanoTime();
        ClockFailure reason =
                failed ? ClockFailure.ERROR : micros == null ? ClockFailure.NO_TIME : null;
        return new PeerClock(startNanos, endNanos, beforeMs, afterMs, micros, reason);
    }

    // 只读取两个实际生效的选项。缺少证据时不推测 JVM 默认值，也不输出启动参数。
    static Map<String, Object> readCompilerOptions(
            Supplier<com.sun.management.HotSpotDiagnosticMXBean> source) {
        try {
            var bean = source.get();
            if (bean == null) return Map.of();
            int level = Integer.parseInt(bean.getVMOption("TieredStopAtLevel").getValue());
            String enabled = bean.getVMOption("TieredCompilation").getValue();
            if (level < 0 || !("true".equals(enabled) || "false".equals(enabled))) return Map.of();
            return Map.of(
                    "tieredStopAtLevel", level, "tieredCompilation", Boolean.valueOf(enabled));
        } catch (RuntimeException | LinkageError unavailable) {
            return Map.of();
        }
    }

    // Docker 内可见的 cgroup 根目录。宿主机或不可读的计数器不能当作零限流。
    private static Path cpuStatPath() {
        try {
            if ("Linux".equals(System.getProperty("os.name"))) {
                for (String name : List.of("cpu.stat", "cpu/cpu.stat", "cpu,cpuacct/cpu.stat")) {
                    Path path = Path.of("/sys/fs/cgroup", name);
                    if (Files.isReadable(path)) return path;
                }
            }
        } catch (SecurityException ignored) {
            // 受限环境仍采集 JVM 指标。
        }
        return null;
    }

    static Map<String, Long> readCpuStat(Path path) {
        var cpu = new LinkedHashMap<String, Long>();
        try {
            for (String line : Files.readAllLines(path)) {
                String[] parts = line.split("\\s+");
                if (parts.length != 2) continue;
                switch (parts[0]) {
                    case "nr_periods" -> cpu.put("periods", Long.parseLong(parts[1]));
                    case "nr_throttled" -> cpu.put("throttledPeriods", Long.parseLong(parts[1]));
                    case "throttled_usec" -> cpu.put("throttledMicros", Long.parseLong(parts[1]));
                    case "throttled_time" ->
                            cpu.put(
                                    "throttledMicros",
                                    TimeUnit.NANOSECONDS.toMicros(Long.parseLong(parts[1])));
                }
            }
        } catch (IOException | SecurityException | NumberFormatException ignored) {
            return Map.of();
        }
        return cpu;
    }

    private static void gauge(Map<String, Object> sample, String key, double value) {
        if (Double.isFinite(value)) sample.put(key, (long) value);
    }

    private static void timer(Map<String, Object> sample, String key, Timer timer) {
        if (timer != null) {
            sample.put(
                    key,
                    Map.of(
                            "count",
                            timer.count(),
                            "totalMs",
                            timer.totalTime(TimeUnit.MILLISECONDS)));
        }
    }

    @PreDestroy
    void stop() {
        sampler.shutdownNow();
    }
}
