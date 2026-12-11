package com.example.voucherflow;

import java.sql.SQLException;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LongSummaryStatistics;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.springframework.jdbc.core.JdbcTemplate;

import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;

import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordingStream;

/** 启用诊断时，采集单轮排队压测中 API 进程的连接池和事务提交观测数据。 */
final class QueuedLoadDiagnostics implements AutoCloseable {
    private static final String SOCKET_READ = "jdk.SocketRead";
    private static final int THRESHOLD_MS = 10;
    private final ArrayList<Map<String, Object>> poolSamples = new ArrayList<>();
    private final ArrayList<Map<String, Object>> lockSamples = new ArrayList<>();
    private final ArrayList<Map<String, Object>> resourceSamples = new ArrayList<>();
    private int lockSampleFailures;
    private String lockSampleError = "";
    private int resourceSampleFailures;
    private final TreeMap<Long, LongSummaryStatistics> commitReadNanos = new TreeMap<>();
    private ScheduledExecutorService sampler;
    private RecordingStream recording;
    private JdbcTemplate jdbc;
    private RowLocks initialLocks;

    private record RowLocks(long waits, long waitMs) {}

    static QueuedLoadDiagnostics start(JdbcTemplate jdbc) throws SQLException {
        var diagnostics = new QueuedLoadDiagnostics();
        if (Boolean.getBoolean("vf.load.apiDiagnostics")) {
            diagnostics.jdbc = jdbc;
            diagnostics.initialLocks = diagnostics.rowLocks();
            var hikari = jdbc.getDataSource().unwrap(HikariDataSource.class);
            diagnostics.startSampling(hikari.getHikariPoolMXBean(), hikari.getMaximumPoolSize());
        }
        return diagnostics;
    }

    private RowLocks rowLocks() {
        return jdbc.query("""
                SHOW GLOBAL STATUS WHERE Variable_name IN ('Innodb_row_lock_waits','Innodb_row_lock_time')
                """, rs -> {
            var counters = new TreeMap<String, Long>(String.CASE_INSENSITIVE_ORDER);
            while (rs.next())
                counters.put(rs.getString(1), rs.getLong(2));
            if (counters.size() != 2)
                throw new IllegalStateException("MySQL row lock counters are unavailable");
            return new RowLocks(counters.get("Innodb_row_lock_waits"), counters.get("Innodb_row_lock_time"));
        });
    }

    private void startSampling(HikariPoolMXBean pool, int capacity) {
        recording = new RecordingStream();
        try {
            recording.enable(SOCKET_READ).withThreshold(Duration.ofMillis(THRESHOLD_MS)).withStackTrace();
            recording.onEvent(SOCKET_READ, this::observeRead);
            recording.startAsync();
            sampler = Executors.newSingleThreadScheduledExecutor();
            var os = ManagementFactory.getPlatformMXBean(com.sun.management.OperatingSystemMXBean.class);
            sampler.scheduleAtFixedRate(() -> {
                    poolSamples.add(Map.of(
                            "sampleEpochMs", System.currentTimeMillis(),
                            "active", pool.getActiveConnections(),
                            "pending", pool.getThreadsAwaitingConnection(),
                            "capacity", capacity));
                    if (Boolean.getBoolean("vf.load.lockSamples")) {
                        try {
                            sampleResources(os);
                        } catch (org.springframework.dao.DataAccessException error) {
                            resourceSampleFailures++;
                        }
                        try {
                            sampleLocks();
                        } catch (org.springframework.dao.DataAccessException error) {
                            lockSampleFailures++;
                            lockSampleError = error.getMostSpecificCause().getMessage();
                        }
                    }
                }, 0, 1, TimeUnit.SECONDS);
        } catch (RuntimeException ex) {
            close();
            throw ex;
        }
    }

    private void sampleResources(com.sun.management.OperatingSystemMXBean os) {
        var counters = jdbc.query("""
                SHOW GLOBAL STATUS WHERE Variable_name IN
                  ('Threads_running','Innodb_data_pending_fsyncs','Innodb_data_fsyncs',
                   'Innodb_os_log_fsyncs','Innodb_log_waits','Innodb_log_writes')
                """, rs -> {
            var result = new TreeMap<String, Long>();
            while (rs.next()) result.put(rs.getString(1), rs.getLong(2));
            return result;
        });
        resourceSamples.add(Map.of("sampleEpochMs", System.currentTimeMillis(),
                "hostCpuLoad", os.getCpuLoad(), "benchmarkJvmCpuLoad", os.getProcessCpuLoad(),
                "mysqlGlobalStatus", counters));
    }

    // Sample transaction age and the current blocker. DIGEST_TEXT excludes bound values.
    private void sampleLocks() {
        lockSamples.addAll(jdbc.queryForList("""
                SELECT UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS sampleEpochMs,
                       l.OBJECT_NAME AS tableName,l.INDEX_NAME AS indexName,l.LOCK_MODE AS lockMode,
                       CAST(w.REQUESTING_ENGINE_TRANSACTION_ID AS CHAR) AS waitingTransaction,
                       CAST(w.BLOCKING_ENGINE_TRANSACTION_ID AS CHAR) AS blockingTransaction,
                       TIMESTAMPDIFF(MICROSECOND,b.trx_started,NOW(6))/1000 AS blockerTransactionAgeMs,
                       s.DIGEST_TEXT AS waitingSql,
                       COALESCE(h.DIGEST_TEXT,IF(t.EVENT_ID=w.BLOCKING_EVENT_ID,t.DIGEST_TEXT,NULL)) AS blockingSql,
                       t.DIGEST_TEXT AS blockingSessionSql
                FROM performance_schema.data_lock_waits w
                JOIN performance_schema.data_locks l
                  ON l.ENGINE=w.ENGINE AND l.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID
                LEFT JOIN information_schema.innodb_trx b ON b.trx_id=CAST(w.BLOCKING_ENGINE_TRANSACTION_ID AS CHAR)
                LEFT JOIN performance_schema.events_statements_current s ON s.THREAD_ID=w.REQUESTING_THREAD_ID
                LEFT JOIN performance_schema.events_statements_current t ON t.THREAD_ID=w.BLOCKING_THREAD_ID
                LEFT JOIN performance_schema.events_statements_history h
                  ON h.THREAD_ID=w.BLOCKING_THREAD_ID AND h.EVENT_ID=w.BLOCKING_EVENT_ID
                WHERE l.OBJECT_SCHEMA=DATABASE() LIMIT 16
                """));
    }

    private void observeRead(RecordedEvent event) {
        var trace = event.getStackTrace();
        if (trace == null)
            return;
        for (var frame : trace.getFrames()) {
            if (!frame.isJavaFrame())
                continue;
            var method = frame.getMethod();
            if (method.getName().equals("commit")
                    && method.getType().getName().equals("com.mysql.cj.jdbc.ConnectionImpl")) {
                commitReadNanos.computeIfAbsent(
                        event.getEndTime().getEpochSecond(), ignored -> new LongSummaryStatistics())
                        .accept(event.getDuration().toNanos());
                return;
            }
        }
    }

    Map<String, Object> finish() {
        if (recording == null)
            return Map.of();
        var endLocks = rowLocks();
        // 在逐张核验票据前停止采样。stop() 会处理尚未读完的 JFR 事件。
        sampler.shutdownNow();
        sampler.close();
        recording.stop();
        var slowReads = commitReadNanos.entrySet().stream().map(entry -> {
            var stats = entry.getValue();
            return Map.of("endEpochSecond", entry.getKey(), "count", stats.getCount(),
                    "maxMs", stats.getMax() / 1_000_000.0, "totalMs", stats.getSum() / 1_000_000.0);
        }).toList();
        return Map.of("hikari", poolSamples, "lockSamples", lockSamples, "lockSampleFailures", lockSampleFailures,
                "lockSampleError", lockSampleError, "commitSocketReadThresholdMs", THRESHOLD_MS,
                "slowCommitSocketReads", slowReads, "innodbRowLockWaits", endLocks.waits - initialLocks.waits,
                "innodbRowLockWaitMs", endLocks.waitMs - initialLocks.waitMs,
                "resourceSamples", resourceSamples, "resourceSampleFailures", resourceSampleFailures);
    }

    @Override
    public void close() {
        if (sampler != null) {
            sampler.shutdownNow();
            sampler.close();
        }
        if (recording != null)
            recording.close();
    }
}
