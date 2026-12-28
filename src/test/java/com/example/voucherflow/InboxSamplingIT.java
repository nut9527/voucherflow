package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.support.MySqlIntegrationTest;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.testcontainers.mysql.MySQLContainer;
import tools.jackson.databind.ObjectMapper;

/** Compare both collectors on a known, bounded row wait in a disposable database. */
class InboxSamplingIT extends MySqlIntegrationTest {
    @Autowired MySQLContainer database;

    @Test
    void samplesSameWaitThenSeesTheRelease() throws Exception {
        long id = testStoreId();
        try (var observer =
                        new SingleConnectionDataSource(
                                database.getJdbcUrl(), "root", database.getPassword(), true);
                var holder = jdbc.getDataSource().getConnection();
                var waiter = jdbc.getDataSource().getConnection();
                var executor = Executors.newSingleThreadExecutor()) {
            var monitor = new JdbcTemplate(observer);
            monitor.update(
                    "UPDATE performance_schema.setup_consumers SET ENABLED='YES' WHERE NAME='events_waits_current'");
            var light = new QueuedLoadDiagnostics(monitor);
            var full = new QueuedLoadDiagnostics(monitor);
            long holderId = connectionId(holder), waiterId = connectionId(waiter);
            holder.setAutoCommit(false);
            waiter.setAutoCommit(false);
            try {
                lock(holder, id);
                // Leave a newer, unrelated statement on the blocker before the second session
                // waits.
                try (var other = holder.createStatement()) {
                    other.execute("DO 1");
                }
                var waiting =
                        executor.submit(
                                () -> {
                                    lock(waiter, id);
                                    return true;
                                });
                try {
                    for (int i = 0; i < 20; i++) {
                        light.sampleSessionsAndLocks();
                        if (!locks(light).isEmpty()) break;
                        Thread.sleep(20);
                    }
                    assertThat(locks(light)).isNotEmpty();
                    full.sampleDatabase(null);
                    // Alternate the order after warmup. Compare on the same connection while the
                    // row is locked.
                    int before = timeline(light).size();
                    for (int i = 0; i < 8; i++) {
                        if (i % 2 == 0) full.sampleDatabase(null);
                        light.sampleSessionsAndLocks();
                        if (i % 2 != 0) full.sampleDatabase(null);
                    }
                    assertThat(waiting.isDone()).isFalse();
                    verify(light, before, holderId, waiterId, true);
                    verify(full, 1, holderId, waiterId, false);
                } finally {
                    holder.rollback();
                }
                assertThat(waiting.get(5, TimeUnit.SECONDS)).isTrue();
            } finally {
                waiter.rollback();
            }
            light.sampleSessionsAndLocks();
            full.sampleDatabase(null);
            assertThat(timeline(light).getLast().get("lockRows")).isEqualTo(0);
            assertThat(timeline(full).getLast().get("lockRows")).isEqualTo(0);
        }
    }

    private static void verify(
            QueuedLoadDiagnostics d, int from, long blocker, long waiter, boolean light) {
        var ticks = timeline(d).subList(from, from + 8);
        for (var tick : ticks) {
            assertThat(tick.get("lockRows")).isEqualTo(1);
            assertThat(tick.containsKey("logFileIo")).isEqualTo(!light);
            assertThat((List<?>) tick.get("sessions")).isNotEmpty();
        }
        for (var row : locks(d)) {
            assertThat(((Number) row.get("waitingConnectionId")).longValue()).isEqualTo(waiter);
            assertThat(((Number) row.get("blockingConnectionId")).longValue()).isEqualTo(blocker);
            assertThat(row.get("tableName")).isEqualTo("stores");
            assertThat(row.get("blockingSessionStatement")).isNull();
            assertThat(row.get("waitingStatement")).isEqualTo("statement/sql/select");
            assertThat(row.get("blockingStatement")).isEqualTo("statement/sql/select");
            assertThat(row.toString()).doesNotContainIgnoringCase("SELECT id FROM");
        }
        var row = locks(d).getFirst();
        var report =
                Map.of(
                        "light",
                        light,
                        "durationMs",
                        ticks.stream().map(t -> t.get("durationMs")).toList(),
                        "lockQueryMs",
                        ticks.stream().map(t -> t.get("lockQueryMs")).toList(),
                        "waiting",
                        String.valueOf(row.get("waitingStatement")),
                        "blocking",
                        String.valueOf(row.get("blockingStatement")),
                        "waitingBasis",
                        row.get("waitingBasis"),
                        "blockingBasis",
                        row.get("blockingBasis"));
        System.out.println("VF_TEST_SAMPLE " + new ObjectMapper().writeValueAsString(report));
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> timeline(QueuedLoadDiagnostics d) {
        return (List<Map<String, Object>>) d.databaseReport().get("mysqlSampleTimeline");
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> locks(QueuedLoadDiagnostics d) {
        return (List<Map<String, Object>>) d.databaseReport().get("lockSamples");
    }

    private static long connectionId(Connection connection) throws SQLException {
        try (var st = connection.createStatement();
                var rs = st.executeQuery("SELECT CONNECTION_ID()")) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private static void lock(Connection connection, long id) throws SQLException {
        try (var st = connection.prepareStatement("SELECT id FROM stores WHERE id=? FOR UPDATE")) {
            st.setQueryTimeout(15);
            st.setLong(1, id);
            try (var rs = st.executeQuery()) {
                assertThat(rs.next()).isTrue();
            }
        }
    }
}
