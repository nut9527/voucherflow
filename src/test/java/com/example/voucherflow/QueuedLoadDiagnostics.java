package com.example.voucherflow;

import com.sun.management.OperatingSystemMXBean;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.LongSummaryStatistics;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordingStream;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;

/** 采集发压 JVM 和宿主机资源。独立门店模式下本 JVM 的连接池和提交数据仅代表压测驱动。 */
final class QueuedLoadDiagnostics implements AutoCloseable {
    private static final String SOCKET_READ = "jdk.SocketRead";
    private static final int THRESHOLD_MS = 10;
    private final ArrayList<Map<String, Object>> poolSamples = new ArrayList<>();
    private final ArrayList<Map<String, Object>> lockSamples = new ArrayList<>();
    private final ArrayList<Map<String, Object>> resourceSamples = new ArrayList<>();
    private final ArrayList<Map<String, Object>> mysqlSampleTimeline = new ArrayList<>();
    private final ArrayList<Map<String, Object>> hostSamples = new ArrayList<>();
    private volatile Map<String, Object> latestHost;
    private long previousHostNanos;
    private long previousStartNanos;
    private int lockSampleFailures;
    private String lockSampleError = "";
    private int resourceSampleFailures;
    private int fileIoSampleFailures;
    private int sessionSampleFailures;
    private final TreeMap<Long, LongSummaryStatistics> commitReadNanos = new TreeMap<>();
    private ScheduledExecutorService sampler;
    private RecordingStream recording;
    private final JdbcTemplate jdbc;
    private RowLocks initialLocks;
    private InboxDeadlockMonitor deadlocks;

    private record RowLocks(long waits, long waitMs) {}

    QueuedLoadDiagnostics(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    static QueuedLoadDiagnostics start(JdbcTemplate jdbc) throws SQLException {
        var diagnostics = new QueuedLoadDiagnostics(jdbc);
        boolean api = Boolean.getBoolean("vf.load.apiDiagnostics");
        boolean ingress =
                Boolean.getBoolean("vf.load.ingressDiagnostics")
                        || Boolean.getBoolean("vf.load.workerDiagnostics");
        if (!api && !ingress) return diagnostics;
        try {
            if (api) diagnostics.initialLocks = diagnostics.rowLocks();
            var os =
                    ManagementFactory.getOperatingSystemMXBean()
                                    instanceof OperatingSystemMXBean bean
                            ? bean
                            : null;
            // 锁快照可能阻塞超过一秒，不能让它遮住同时发生的宿主机资源变化。
            diagnostics.sampler = Executors.newScheduledThreadPool(api && ingress ? 2 : 1);
            if (ingress) {
                diagnostics.latestHost = Map.of();
                long origin = System.nanoTime();
                diagnostics.sampler.scheduleAtFixedRate(
                        () -> diagnostics.sampleHost(os, origin), 0, 1, TimeUnit.SECONDS);
            }
            if (api) {
                var hikari = jdbc.getDataSource().unwrap(HikariDataSource.class);
                diagnostics.startSampling(
                        hikari.getHikariPoolMXBean(), hikari.getMaximumPoolSize(), os);
            }
        } catch (SQLException | RuntimeException ex) {
            diagnostics.close();
            throw ex;
        }
        return diagnostics;
    }

    private RowLocks rowLocks() {
        return jdbc.query(
                """
                SHOW GLOBAL STATUS WHERE Variable_name IN ('Innodb_row_lock_waits','Innodb_row_lock_time')
                """,
                rs -> {
                    var counters = new TreeMap<String, Long>(String.CASE_INSENSITIVE_ORDER);
                    while (rs.next()) counters.put(rs.getString(1), rs.getLong(2));
                    if (counters.size() != 2)
                        throw new IllegalStateException("MySQL row lock counters are unavailable");
                    return new RowLocks(
                            counters.get("Innodb_row_lock_waits"),
                            counters.get("Innodb_row_lock_time"));
                });
    }

    private void startSampling(HikariPoolMXBean pool, int capacity, OperatingSystemMXBean os) {
        boolean sessions = Boolean.getBoolean("vf.load.sessionSamples");
        boolean full = Boolean.getBoolean("vf.load.lockSamples");
        if (sessions) deadlocks = new InboxDeadlockMonitor(jdbc);
        recording = new RecordingStream();
        recording
                .enable(SOCKET_READ)
                .withThreshold(Duration.ofMillis(THRESHOLD_MS))
                .withStackTrace();
        recording.onEvent(SOCKET_READ, this::observeRead);
        recording.startAsync();
        sampler.scheduleAtFixedRate(
                () -> {
                    poolSamples.add(
                            Map.of(
                                    "sampleEpochMs", System.currentTimeMillis(),
                                    "active", pool.getActiveConnections(),
                                    "pending", pool.getThreadsAwaitingConnection(),
                                    "capacity", capacity));
                    if (sessions) sampleSessionsAndLocks();
                    else if (full) sampleDatabase(os);
                },
                0,
                1,
                TimeUnit.SECONDS);
    }

    private static void cpu(Map<String, Object> sample, OperatingSystemMXBean os) {
        if (os == null) return;
        double host = os.getCpuLoad();
        if (host >= 0 && host <= 1) sample.put("hostCpuLoad", host);
        double driver = os.getProcessCpuLoad();
        if (driver >= 0 && driver <= 1) sample.put("benchmarkJvmCpuLoad", driver);
    }

    Map<String, Object> sampleHost(OperatingSystemMXBean os, long originNanos) {
        long start = System.nanoTime();
        var sample = new LinkedHashMap<String, Object>();
        sample.put("sampleEpochMs", System.currentTimeMillis());
        long delay = start - originNanos - TimeUnit.SECONDS.toNanos(hostSamples.size());
        sample.put("sampleDelayMs", Math.max(0, delay) / 1_000_000.0);
        if (!hostSamples.isEmpty())
            sample.put("intervalMs", (start - previousHostNanos) / 1_000_000.0);
        previousHostNanos = start;
        try {
            ManagementFactory.getGarbageCollectorMXBeans().stream()
                    .mapToLong(GarbageCollectorMXBean::getCollectionTime)
                    .filter(ms -> ms >= 0)
                    .reduce(Long::sum)
                    .ifPresent(ms -> sample.put("gcMs", ms));
            var jit = ManagementFactory.getCompilationMXBean();
            if (jit != null && jit.isCompilationTimeMonitoringSupported())
                sample.put("jitMs", jit.getTotalCompilationTime());
            if (os != null) {
                long free = os.getFreeMemorySize();
                if (free >= 0) sample.put("hostFreeMemoryBytes", free);
                long cpuTime = os.getProcessCpuTime();
                if (cpuTime >= 0) sample.put("processCpuMs", cpuTime / 1_000_000.0);
                cpu(sample, os);
            }
        } catch (RuntimeException ex) {
            // 保留不完整的样本，单个计数器异常不取消后续调度。
            sample.put("error", ex.getClass().getSimpleName());
        }
        sample.put("snapshotCostMs", (System.nanoTime() - start) / 1_000_000.0);
        hostSamples.add(sample);
        latestHost = sample;
        return sample;
    }

    void sampleDatabase(OperatingSystemMXBean os) {
        sampleDatabase(os, true);
    }

    void sampleSessionsAndLocks() {
        sampleDatabase(null, false);
    }

    // 复用驱动连接，在每秒中点取累计值，错开持续窗口第 10、50 秒的主库快照。
    void scheduleCommitIo(long startNanos) {
        sampler.scheduleAtFixedRate(
                () -> sampleCommitIo(startNanos),
                startNanos + TimeUnit.MILLISECONDS.toNanos(500) - System.nanoTime(),
                TimeUnit.SECONDS.toNanos(1),
                TimeUnit.NANOSECONDS);
    }

    void sampleCommitIo(long startNanos) {
        var tick = new LinkedHashMap<String, Object>();
        long start = System.nanoTime();
        tick.put("mode", "COMMIT_IO");
        tick.put("driverStartEpochMs", System.currentTimeMillis());
        tick.put("offsetMs", TimeUnit.NANOSECONDS.toMillis(start - startNanos));
        sampleLogFiles(tick, start);
        try {
            // 统计服务端显式 COMMIT，不把 Hikari 等待或隐式提交算进来。
            tick.put(
                    "explicitCommit",
                    jdbc.queryForMap(
                            """
                    SELECT COUNT_STAR AS attempts, SUM_TIMER_WAIT/1000000000 AS totalMs,
                           MAX_TIMER_WAIT/1000000000 AS maxMs
                    FROM performance_schema.events_statements_summary_global_by_event_name
                    WHERE EVENT_NAME='statement/sql/commit'
                    """));
        } catch (DataAccessException error) {
            tick.put("commitError", failure(error));
        }
        tick.put("durationMs", (System.nanoTime() - start) / 1_000_000.0);
        tick.put("driverEndEpochMs", System.currentTimeMillis());
        mysqlSampleTimeline.add(tick);
    }

    // 与其他 MySQL 采样互斥，复用驱动的一条连接。上次拒绝在热门开场后第 25 秒。
    void sampleStore(long hotStartNanos) {
        sampler.scheduleWithFixedDelay(
                new Runnable() {
                    long next;

                    @Override
                    public void run() {
                        long now = System.nanoTime();
                        if (next != 0 && now < next) return;
                        long relativeMs = TimeUnit.NANOSECONDS.toMillis(now - hotStartNanos);
                        boolean focused = relativeMs >= 20_000 && relativeMs < 30_000;
                        next = now + TimeUnit.MILLISECONDS.toNanos(focused ? 40 : 250);
                        sampleDatabase(null, false, true);
                    }
                },
                0,
                40,
                TimeUnit.MILLISECONDS);
    }

    // 每次尝试均留一行，区分零阻塞、未采到和查询失败。驱动时钟与数据库时钟分别保留。
    private void sampleDatabase(OperatingSystemMXBean os, boolean full) {
        sampleDatabase(os, full, false);
    }

    private void sampleDatabase(OperatingSystemMXBean os, boolean full, boolean store) {
        var tick = new LinkedHashMap<String, Object>();
        long start = System.nanoTime();
        tick.put("driverStartEpochMs", System.currentTimeMillis());
        tick.put("mode", full ? "FULL" : "SESSIONS");
        if (!mysqlSampleTimeline.isEmpty())
            tick.put("intervalMs", (start - previousStartNanos) / 1_000_000.0);
        previousStartNanos = start;
        try {
            int before = lockSamples.size();
            sampleLocks(full);
            tick.put("lockRows", lockSamples.size() - before);
        } catch (DataAccessException error) {
            lockSampleFailures++;
            lockSampleError = failure(error);
            tick.put("lockError", lockSampleError);
        }
        long afterLocks = System.nanoTime();
        tick.put("lockStartNanos", start);
        tick.put("lockEndNanos", afterLocks);
        tick.put("lockQueryMs", (afterLocks - start) / 1_000_000.0);
        if (full) sampleInstance(tick, os, afterLocks);
        if (store) sampleLogFiles(tick, afterLocks);
        long sessionStart = System.nanoTime();
        try {
            tick.put("sessions", sampleSessions());
        } catch (DataAccessException error) {
            sessionSampleFailures++;
            tick.put("sessionError", failure(error));
        }
        long sessionEnd = System.nanoTime();
        tick.put("sessionStartNanos", sessionStart);
        tick.put("sessionEndNanos", sessionEnd);
        tick.put("sessionQueryMs", (sessionEnd - sessionStart) / 1_000_000.0);
        if (deadlocks != null) deadlocks.sample();
        tick.put("durationMs", (System.nanoTime() - start) / 1_000_000.0);
        tick.put("driverEndEpochMs", System.currentTimeMillis());
        mysqlSampleTimeline.add(tick);
    }

    private void sampleInstance(
            Map<String, Object> tick, OperatingSystemMXBean os, long afterLocks) {
        try {
            sampleResources(os);
        } catch (DataAccessException error) {
            resourceSampleFailures++;
            tick.put("resourceError", failure(error));
        }
        long afterStatus = System.nanoTime();
        tick.put("resourceQueryMs", (afterStatus - afterLocks) / 1_000_000.0);
        sampleLogFiles(tick, afterStatus);
    }

    private void sampleLogFiles(Map<String, Object> tick, long afterStatus) {
        try {
            // Performance Schema 时间以皮秒累计。MISC 含 sync、open、close 等，不能当作纯刷盘时间。
            tick.put(
                    "logFileIo",
                    jdbc.queryForList(
                            """
                    SELECT UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS databaseEpochMs,
                           EVENT_NAME AS eventName, COUNT_WRITE AS writeCount, SUM_NUMBER_OF_BYTES_WRITE AS bytesWritten,
                           SUM_TIMER_WRITE/1000000000 AS writeWaitMs, COUNT_MISC AS miscOperations,
                           SUM_TIMER_MISC/1000000000 AS miscWaitMs
                    FROM performance_schema.file_summary_by_event_name
                    WHERE EVENT_NAME IN ('wait/io/file/innodb/innodb_log_file','wait/io/file/sql/binlog')
                    """));
        } catch (DataAccessException error) {
            fileIoSampleFailures++;
            tick.put("fileIoError", failure(error));
        }
        long afterFileIo = System.nanoTime();
        tick.put("fileIoQueryMs", (afterFileIo - afterStatus) / 1_000_000.0);
    }

    // 仅取本库其他活跃连接的事件类别。未开启等待采集时保留连接，空事件不能证明没有等待。
    private List<Map<String, Object>> sampleSessions() {
        return jdbc.queryForList(
                """
                SELECT TIMESTAMPDIFF(MICROSECOND,'1970-01-01 00:00:00',UTC_TIMESTAMP(6)) AS databaseEpochUs,
                       t.PROCESSLIST_ID AS connectionId, s.EVENT_NAME AS statementEvent,
                       s.TIMER_WAIT/1000000 AS statementElapsedUs,
                       w.EVENT_NAME AS waitEvent, w.OPERATION AS waitOperation,
                       CASE
                           WHEN t.PROCESSLIST_STATE IS NULL OR t.PROCESSLIST_STATE='' THEN NULL
                           WHEN LOWER(t.PROCESSLIST_STATE) LIKE 'waiting%lock%' THEN 'LOCK'
                           WHEN LOWER(t.PROCESSLIST_STATE) LIKE '%binlog%'
                             OR LOWER(t.PROCESSLIST_STATE) LIKE '%binary log%'
                             OR LOWER(t.PROCESSLIST_STATE) LIKE '%redo log%' THEN 'LOG'
                           WHEN LOWER(t.PROCESSLIST_STATE) LIKE '%commit%' THEN 'COMMIT'
                           ELSE 'OTHER'
                       END AS state
                FROM performance_schema.threads t
                LEFT JOIN performance_schema.events_statements_current s
                  ON s.THREAD_ID=t.THREAD_ID AND s.END_EVENT_ID IS NULL
                LEFT JOIN performance_schema.events_waits_current w
                  ON w.THREAD_ID=t.THREAD_ID AND w.END_EVENT_ID IS NULL
                WHERE t.TYPE='FOREGROUND' AND t.PROCESSLIST_DB=DATABASE()
                  AND t.PROCESSLIST_ID<>CONNECTION_ID() AND t.PROCESSLIST_COMMAND<>'Sleep'
                """);
    }

    // 驱动错误文本可能带有连接地址、账号或 SQL 参数。
    private static String failure(DataAccessException error) {
        var cause = error.getMostSpecificCause();
        return cause.getClass().getSimpleName()
                + (cause instanceof SQLException sql ? " code=" + sql.getErrorCode() : "");
    }

    private void sampleResources(OperatingSystemMXBean os) {
        var counters =
                jdbc.query(
                        """
                SHOW GLOBAL STATUS WHERE Variable_name IN
                  ('Threads_running','Innodb_data_pending_fsyncs','Innodb_data_fsyncs',
                   'Innodb_os_log_fsyncs','Innodb_os_log_pending_fsyncs','Innodb_os_log_written',
                   'Innodb_log_waits','Innodb_log_writes','Innodb_log_write_requests',
                   'Innodb_redo_log_current_lsn','Innodb_redo_log_flushed_to_disk_lsn',
                   'Innodb_row_lock_waits','Innodb_row_lock_time')
                """,
                        rs -> {
                            Map<String, Long> result = new TreeMap<>();
                            while (rs.next()) result.put(rs.getString(1), rs.getLong(2));
                            return result;
                        });
        var sample = new LinkedHashMap<String, Object>();
        sample.put("sampleEpochMs", System.currentTimeMillis());
        sample.put("mysqlGlobalStatus", counters);
        // CPU 读数基于上次调用以来的区间，两个采样任务复用同一次读数。
        var host = latestHost;
        if (host == null) {
            cpu(sample, os);
        } else if (!host.isEmpty()) {
            sample.put("cpuSampleEpochMs", host.get("sampleEpochMs"));
            if (host.containsKey("hostCpuLoad")) sample.put("hostCpuLoad", host.get("hostCpuLoad"));
            if (host.containsKey("benchmarkJvmCpuLoad"))
                sample.put("benchmarkJvmCpuLoad", host.get("benchmarkJvmCpuLoad"));
        }
        resourceSamples.add(sample);
    }

    // 按等待边查询，先匹配线程和事件号，再读取对应语句类别。当前语句不能代替已经丢失的持锁语句。
    private void sampleLocks(boolean full) {
        String ages =
                full
                        ? """
                TIMESTAMPDIFF(MICROSECOND,a.trx_wait_started,NOW(6))/1000 AS waitingAgeMs,
                TIMESTAMPDIFF(MICROSECOND,b.trx_started,NOW(6))/1000 AS blockerTransactionAgeMs,
                """
                        : "";
        String transactions =
                full
                        ? """
                LEFT JOIN information_schema.innodb_trx a ON a.trx_id=CAST(w.REQUESTING_ENGINE_TRANSACTION_ID AS CHAR)
                LEFT JOIN information_schema.innodb_trx b ON b.trx_id=CAST(w.BLOCKING_ENGINE_TRANSACTION_ID AS CHAR)
                """
                        : "";
        lockSamples.addAll(
                jdbc.queryForList(
                        """
                SELECT STRAIGHT_JOIN UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS sampleEpochMs,
                       l.OBJECT_NAME AS tableName,l.INDEX_NAME AS indexName,
                       l.LOCK_TYPE AS lockType,l.LOCK_MODE AS lockMode,
                       bl.OBJECT_NAME AS blockingTableName,bl.INDEX_NAME AS blockingIndexName,
                       bl.LOCK_TYPE AS blockingLockType,bl.LOCK_MODE AS blockingLockMode,
                       wt.PROCESSLIST_ID AS waitingConnectionId,bt.PROCESSLIST_ID AS blockingConnectionId,
                       CAST(w.REQUESTING_ENGINE_TRANSACTION_ID AS CHAR) AS waitingTransaction,
                       CAST(w.BLOCKING_ENGINE_TRANSACTION_ID AS CHAR) AS blockingTransaction,
                       %s
                       COALESCE(sh.EVENT_NAME,IF(s.END_EVENT_ID IS NULL AND s.EVENT_ID<=w.REQUESTING_EVENT_ID,
                                                 s.EVENT_NAME,NULL)) AS waitingStatement,
                       COALESCE(th.EVENT_NAME,IF(t.END_EVENT_ID IS NULL AND t.EVENT_ID<=w.BLOCKING_EVENT_ID,
                                                 t.EVENT_NAME,NULL)) AS blockingStatement,
                       CASE WHEN sh.EVENT_ID=w.REQUESTING_EVENT_ID THEN 'EXACT'
                            WHEN sh.EVENT_ID IS NOT NULL THEN 'HISTORY_RANGE'
                            WHEN s.END_EVENT_ID IS NULL AND s.EVENT_ID=w.REQUESTING_EVENT_ID THEN 'EXACT'
                            WHEN s.END_EVENT_ID IS NULL AND s.EVENT_ID<w.REQUESTING_EVENT_ID THEN 'ACTIVE_RANGE' END AS waitingBasis,
                       CASE WHEN th.EVENT_ID=w.BLOCKING_EVENT_ID THEN 'EXACT'
                            WHEN th.EVENT_ID IS NOT NULL THEN 'HISTORY_RANGE'
                            WHEN t.END_EVENT_ID IS NULL AND t.EVENT_ID=w.BLOCKING_EVENT_ID THEN 'EXACT'
                            WHEN t.END_EVENT_ID IS NULL AND t.EVENT_ID<w.BLOCKING_EVENT_ID THEN 'ACTIVE_RANGE' END AS blockingBasis,
                       IF(s.END_EVENT_ID IS NULL,s.EVENT_NAME,NULL) AS waitingSessionStatement,
                       IF(t.END_EVENT_ID IS NULL,t.EVENT_NAME,NULL) AS blockingSessionStatement
                FROM performance_schema.data_lock_waits w
                JOIN performance_schema.data_locks l
                  ON l.ENGINE=w.ENGINE AND l.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID
                LEFT JOIN performance_schema.data_locks bl
                  ON bl.ENGINE=w.ENGINE AND bl.ENGINE_LOCK_ID=w.BLOCKING_ENGINE_LOCK_ID
                LEFT JOIN performance_schema.threads wt ON wt.THREAD_ID=w.REQUESTING_THREAD_ID
                LEFT JOIN performance_schema.threads bt ON bt.THREAD_ID=w.BLOCKING_THREAD_ID
                %s
                LEFT JOIN performance_schema.events_statements_current s ON s.THREAD_ID=w.REQUESTING_THREAD_ID
                LEFT JOIN performance_schema.events_statements_current t ON t.THREAD_ID=w.BLOCKING_THREAD_ID
                LEFT JOIN performance_schema.events_statements_history sh
                  ON sh.THREAD_ID=w.REQUESTING_THREAD_ID AND w.REQUESTING_EVENT_ID BETWEEN sh.EVENT_ID AND sh.END_EVENT_ID
                 AND (sh.NESTING_EVENT_TYPE IS NULL OR sh.NESTING_EVENT_TYPE<>'STATEMENT')
                LEFT JOIN performance_schema.events_statements_history th
                  ON th.THREAD_ID=w.BLOCKING_THREAD_ID AND w.BLOCKING_EVENT_ID BETWEEN th.EVENT_ID AND th.END_EVENT_ID
                 AND (th.NESTING_EVENT_TYPE IS NULL OR th.NESTING_EVENT_TYPE<>'STATEMENT')
                WHERE l.OBJECT_SCHEMA=DATABASE() LIMIT 16
                """
                                .formatted(ages, transactions)));
    }

    private void observeRead(RecordedEvent event) {
        var trace = event.getStackTrace();
        if (trace == null) return;
        for (var frame : trace.getFrames()) {
            if (!frame.isJavaFrame()) continue;
            var method = frame.getMethod();
            if (method.getName().equals("commit")
                    && method.getType().getName().equals("com.mysql.cj.jdbc.ConnectionImpl")) {
                commitReadNanos
                        .computeIfAbsent(
                                event.getEndTime().getEpochSecond(),
                                ignored -> new LongSummaryStatistics())
                        .accept(event.getDuration().toNanos());
                return;
            }
        }
    }

    Map<String, Object> finish() {
        if (sampler == null) return Map.of();
        var endLocks = recording == null ? null : rowLocks();
        // 在逐张核验票据前停止采样。stop() 会处理尚未读完的 JFR 事件。
        sampler.shutdownNow();
        sampler.close();
        if (recording == null) return Map.of("hostSamples", hostSamples);
        recording.stop();
        var slowReads =
                commitReadNanos.entrySet().stream()
                        .map(
                                entry -> {
                                    var stats = entry.getValue();
                                    return Map.of(
                                            "endEpochSecond",
                                            entry.getKey(),
                                            "count",
                                            stats.getCount(),
                                            "maxMs",
                                            stats.getMax() / 1_000_000.0,
                                            "totalMs",
                                            stats.getSum() / 1_000_000.0);
                                })
                        .toList();
        var result = new LinkedHashMap<>(databaseReport());
        if (latestHost != null) result.put("hostSamples", hostSamples);
        result.put("hikari", poolSamples);
        result.put("commitSocketReadThresholdMs", THRESHOLD_MS);
        result.put("slowCommitSocketReads", slowReads);
        result.put("innodbRowLockWaits", endLocks.waits - initialLocks.waits);
        result.put("innodbRowLockWaitMs", endLocks.waitMs - initialLocks.waitMs);
        if (deadlocks != null) result.put("deadlockEvidence", deadlocks.finish());
        return result;
    }

    Map<String, Object> databaseReport() {
        return Map.of(
                "lockSamples",
                lockSamples,
                "lockSampleFailures",
                lockSampleFailures,
                "lockSampleError",
                lockSampleError,
                "resourceSamples",
                resourceSamples,
                "resourceSampleFailures",
                resourceSampleFailures,
                "fileIoSampleFailures",
                fileIoSampleFailures,
                "sessionSampleFailures",
                sessionSampleFailures,
                "mysqlSampleTimeline",
                mysqlSampleTimeline);
    }

    @Override
    public void close() {
        if (sampler != null) {
            sampler.shutdownNow();
            sampler.close();
        }
        if (recording != null) recording.close();
    }
}
