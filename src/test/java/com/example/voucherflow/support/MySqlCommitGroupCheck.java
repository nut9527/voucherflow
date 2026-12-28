package com.example.voucherflow.support;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Locale;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.testcontainers.mysql.MySQLContainer;

/** 显式运行。只修改本测试创建的临时 MySQL，不读外部数据库地址或挂载路径。 */
class MySqlCommitGroupCheck {
    private static final int WARM = 20;
    private static final int ROUNDS = 120;

    @Test
    void compareGroupWaitWithIndependentWriters() throws Exception {
        try (var db = MySqlTestConfiguration.isolatedMySql(true, true, 0)) {
            db.start();
            try (var root = DriverManager.getConnection(db.getJdbcUrl(), "root", db.getPassword());
                    var control = root.createStatement()) {
                control.execute(
                        "CREATE TABLE commit_probe (id INT PRIMARY KEY, revision INT NOT NULL) ENGINE=InnoDB");
                for (int i = 0; i < 8; i++)
                    control.executeUpdate("INSERT INTO commit_probe VALUES (" + i + ",0)");
                long expected = 0;
                for (int writers : new int[] {1, 8}) {
                    for (int threshold : new int[] {0, 4, 4, 0}) {
                        control.execute(
                                "SET GLOBAL binlog_group_commit_sync_no_delay_count=" + threshold);
                        verifySettings(control, threshold);
                        measure(db, writers, threshold);
                        expected += (long) writers * (WARM + ROUNDS);
                        try (var rs =
                                control.executeQuery("SELECT SUM(revision) FROM commit_probe")) {
                            assertThat(rs.next()).isTrue();
                            assertThat(rs.getLong(1)).isEqualTo(expected);
                        }
                    }
                }
            }
        }
    }

    private static void verifySettings(Statement control, int threshold) throws SQLException {
        try (var rs =
                control.executeQuery(
                        """
                SELECT @@GLOBAL.log_bin, @@GLOBAL.sync_binlog, @@GLOBAL.innodb_flush_log_at_trx_commit,
                       @@GLOBAL.binlog_group_commit_sync_delay, @@GLOBAL.binlog_group_commit_sync_no_delay_count
                """)) {
            assertThat(rs.next()).isTrue();
            for (int i = 1; i <= 3; i++) assertThat(rs.getInt(i)).isOne();
            assertThat(rs.getInt(4)).isEqualTo(2000);
            assertThat(rs.getInt(5)).isEqualTo(threshold);
        }
    }

    private static void measure(MySQLContainer db, int writers, int threshold) throws Exception {
        var ready = new CyclicBarrier(writers);
        long[] nanos = new long[writers * ROUNDS];
        try (var pool = Executors.newFixedThreadPool(writers)) {
            var tasks = new ArrayList<Future<Void>>();
            for (int id = 0; id < writers; id++) {
                int row = id;
                tasks.add(
                        pool.submit(
                                () -> {
                                    try (var c =
                                                    DriverManager.getConnection(
                                                            db.getJdbcUrl(),
                                                            db.getUsername(),
                                                            db.getPassword());
                                            var update =
                                                    c.prepareStatement(
                                                            "UPDATE commit_probe SET revision=revision+1 WHERE id=?")) {
                                        c.setAutoCommit(false);
                                        update.setInt(1, row);
                                        for (int i = -WARM; i < ROUNDS; i++) {
                                            assertThat(update.executeUpdate()).isOne();
                                            // 每个连接更新独立行，同时发起提交。连接创建、更新和屏障等待不计入提交耗时。
                                            ready.await(10, TimeUnit.SECONDS);
                                            long start = System.nanoTime();
                                            c.commit();
                                            if (i >= 0)
                                                nanos[row * ROUNDS + i] = System.nanoTime() - start;
                                        }
                                    }
                                    return null;
                                }));
            }
            for (var task : tasks) task.get(90, TimeUnit.SECONDS);
        }
        Arrays.sort(nanos);
        System.out.printf(
                Locale.ROOT,
                "MYSQL_GROUP writers=%d threshold=%d n=%d meanMs=%.4f p50Ms=%.4f p95Ms=%.4f p99Ms=%.4f%n",
                writers,
                threshold,
                nanos.length,
                Arrays.stream(nanos).average().orElseThrow() / 1e6,
                percentile(nanos, 50),
                percentile(nanos, 95),
                percentile(nanos, 99));
    }

    private static double percentile(long[] sorted, int percent) {
        return sorted[Math.ceilDiv(sorted.length * percent, 100) - 1] / 1e6;
    }
}
