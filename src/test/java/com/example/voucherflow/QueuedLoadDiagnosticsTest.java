package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.sun.management.OperatingSystemMXBean;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.springframework.dao.PermissionDeniedDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.ResultSetExtractor;

class QueuedLoadDiagnosticsTest {
    @Test
    void samplesCommitAndLogWaitsIndependentlyWithoutSessionData() {
        var jdbc = mock(JdbcTemplate.class);
        var denied =
                new PermissionDeniedDataAccessException(
                        "private", new SQLException("private", "42000", 1142));
        var io = List.of(Map.<String, Object>of("miscWaitMs", 10.5));
        var commit = Map.<String, Object>of("attempts", 42, "totalMs", 400.0, "maxMs", 30.0);
        when(jdbc.queryForList(contains("file_summary_by_event_name")))
                .thenReturn(io)
                .thenThrow(denied);
        when(jdbc.queryForMap(contains("statement/sql/commit")))
                .thenThrow(denied)
                .thenReturn(commit);
        var diagnostics = new QueuedLoadDiagnostics(jdbc);
        long origin = System.nanoTime();
        diagnostics.sampleCommitIo(origin);
        diagnostics.sampleCommitIo(origin);
        var ticks = (List<?>) diagnostics.databaseReport().get("mysqlSampleTimeline");
        assertThat(ticks).hasSize(2);
        var first = (Map<?, ?>) ticks.getFirst();
        var second = (Map<?, ?>) ticks.getLast();
        assertThat(first.get("logFileIo")).isEqualTo(io);
        assertThat(first.get("commitError")).isEqualTo("SQLException code=1142");
        assertThat(second.get("explicitCommit")).isEqualTo(commit);
        assertThat(second.get("fileIoError")).isEqualTo("SQLException code=1142");
        assertThat(ticks.toString()).doesNotContain("private");
        verify(jdbc, times(2)).queryForList(contains("file_summary_by_event_name"));
        verify(jdbc, times(2)).queryForMap(contains("statement/sql/commit"));
        verifyNoMoreInteractions(jdbc);
    }

    @Test
    void samplesHostWithoutQueryingTheDatabaseAndOmitsUnavailableReadings() {
        var jdbc = mock(JdbcTemplate.class);
        var os = mock(OperatingSystemMXBean.class);
        when(os.getCpuLoad()).thenReturn(-1.0, 0.75);
        when(os.getProcessCpuLoad()).thenReturn(Double.NaN, 0.25);
        when(os.getProcessCpuTime()).thenReturn(-1L, 5_500_000L);
        when(os.getFreeMemorySize()).thenReturn(-1L, 1234L);
        var diagnostics = new QueuedLoadDiagnostics(jdbc);
        long origin = System.nanoTime();
        var first = diagnostics.sampleHost(os, origin);
        assertThat(first)
                .doesNotContainKeys(
                        "intervalMs",
                        "hostCpuLoad",
                        "benchmarkJvmCpuLoad",
                        "processCpuMs",
                        "hostFreeMemoryBytes");
        var second = diagnostics.sampleHost(os, origin);
        assertThat(second)
                .containsEntry("hostCpuLoad", 0.75)
                .containsEntry("benchmarkJvmCpuLoad", 0.25)
                .containsEntry("hostFreeMemoryBytes", 1234L)
                .containsEntry("processCpuMs", 5.5);
        assertThat((long) second.get("sampleEpochMs")).isPositive();
        for (String metric : List.of("intervalMs", "sampleDelayMs", "snapshotCostMs")) {
            assertThat((double) second.get(metric)).isNotNegative();
        }
        assertThat(diagnostics.databaseReport()).containsEntry("mysqlSampleTimeline", List.of());
        verifyNoInteractions(jdbc);
    }

    @Test
    void capturesCounterFailuresWithoutLeakingTheMessageOrCancellingSubsequentSamples() {
        var os = mock(OperatingSystemMXBean.class);
        when(os.getCpuLoad())
                .thenThrow(new UnsupportedOperationException("private"))
                .thenReturn(0.5);
        var diagnostics = new QueuedLoadDiagnostics(mock(JdbcTemplate.class));
        long origin = System.nanoTime();
        var failed = diagnostics.sampleHost(os, origin);
        assertThat(failed).containsEntry("error", "UnsupportedOperationException");
        assertThat(failed.toString()).doesNotContain("private");
        assertThat(diagnostics.sampleHost(os, origin))
                .containsEntry("hostCpuLoad", 0.5)
                .doesNotContainKey("error");
        assertThat(diagnostics.sampleHost(null, origin))
                .doesNotContainKeys("hostCpuLoad", "benchmarkJvmCpuLoad");
    }

    @Test
    void sessionSamplingSkipsInstanceQueriesAndMatchesLockEventsSeparatelyFromCurrentStatements() {
        var jdbc = mock(JdbcTemplate.class);
        var wait =
                Map.<String, Object>of(
                        "waitingConnectionId",
                        13L,
                        "blockingConnectionId",
                        18L,
                        "waitingStatement",
                        "statement/sql/insert",
                        "blockingStatement",
                        "statement/sql/update",
                        "blockingSessionStatement",
                        "statement/sql/select");
        when(jdbc.queryForList(contains("data_lock_waits"))).thenReturn(List.of(wait));
        when(jdbc.queryForList(contains("events_waits_current"))).thenReturn(List.of());
        var diagnostics = new QueuedLoadDiagnostics(jdbc);
        diagnostics.sampleSessionsAndLocks();
        var report = diagnostics.databaseReport();
        assertThat(report)
                .containsEntry("lockSamples", List.of(wait))
                .containsEntry("resourceSamples", List.of());
        var tick = (Map<?, ?>) ((List<?>) report.get("mysqlSampleTimeline")).getFirst();
        assertThat(tick.get("mode")).isEqualTo("SESSIONS");
        assertThat(tick.get("lockRows")).isEqualTo(1);
        assertThat(tick.get("sessions")).isEqualTo(List.of());
        assertThat((long) tick.get("sessionStartNanos"))
                .isGreaterThanOrEqualTo((long) tick.get("lockEndNanos"));
        assertThat(tick.get("resourceQueryMs")).isNull();
        assertThat(tick.get("fileIoQueryMs")).isNull();
        assertThat(tick.get("logFileIo")).isNull();

        var queries = ArgumentCaptor.forClass(String.class);
        verify(jdbc, times(2)).queryForList(queries.capture());
        verifyNoMoreInteractions(jdbc);
        assertThat(queries.getAllValues())
                .allSatisfy(
                        sql ->
                                assertThat(sql)
                                        .doesNotContain(
                                                "innodb_trx",
                                                "file_summary",
                                                "SQL_TEXT",
                                                "DIGEST_TEXT",
                                                "LOCK_DATA"));
        assertThat(queries.getAllValues().getFirst())
                .contains(
                        "sh.EVENT_ID=w.REQUESTING_EVENT_ID",
                        "th.EVENT_ID=w.BLOCKING_EVENT_ID",
                        "s.EVENT_ID=w.REQUESTING_EVENT_ID",
                        "t.EVENT_ID=w.BLOCKING_EVENT_ID",
                        "blockingSessionStatement",
                        "waitingSessionStatement",
                        "l.OBJECT_SCHEMA=DATABASE()");
    }

    @Test
    void failedLightLockQueryKeepsTheSessionSampleAndAllowsTheNextTick() {
        var jdbc = mock(JdbcTemplate.class);
        var session = Map.<String, Object>of("connectionId", 13L);
        when(jdbc.queryForList(contains("data_lock_waits")))
                .thenThrow(
                        new PermissionDeniedDataAccessException(
                                "private query", new SQLException("private value")))
                .thenReturn(List.of());
        when(jdbc.queryForList(contains("events_waits_current"))).thenReturn(List.of(session));
        var diagnostics = new QueuedLoadDiagnostics(jdbc);
        diagnostics.sampleSessionsAndLocks();
        diagnostics.sampleSessionsAndLocks();
        var report = diagnostics.databaseReport();
        assertThat(report)
                .containsEntry("lockSampleFailures", 1)
                .containsEntry("sessionSampleFailures", 0);
        assertThat(report.toString()).doesNotContain("private");
        var ticks = (List<?>) report.get("mysqlSampleTimeline");
        var failed = (Map<?, ?>) ticks.getFirst();
        assertThat(failed.get("lockError")).isNotNull();
        assertThat(failed.get("lockRows")).isNull();
        assertThat(failed.get("sessions")).isEqualTo(List.of(session));
        assertThat(((Map<?, ?>) ticks.getLast()).get("lockRows")).isEqualTo(0);
    }

    @Test
    void keepsSamplingAfterDeniedQueriesAndDistinguishesEmptyLocksAndSessionsFromFailures() {
        var jdbc = mock(JdbcTemplate.class);
        var os = mock(OperatingSystemMXBean.class);
        var denied =
                new PermissionDeniedDataAccessException(
                        "private query", new SQLException("private user", "42000", 1142));
        var wait = Map.<String, Object>of("waitingConnectionId", 12L, "blockingConnectionId", 15L);
        var io = Map.<String, Object>of("writeWaitMs", 33L, "miscWaitMs", 14L);
        var session =
                Map.<String, Object>of(
                        "databaseEpochUs",
                        1234567L,
                        "connectionId",
                        12L,
                        "state",
                        "COMMIT",
                        "statementEvent",
                        "statement/sql/commit");
        when(jdbc.queryForList(contains("data_lock_waits")))
                .thenThrow(denied)
                .thenReturn(List.of())
                .thenReturn(List.of(wait));
        when(jdbc.query(
                        contains("SHOW GLOBAL STATUS"),
                        ArgumentMatchers.<ResultSetExtractor<Map<String, Long>>>any()))
                .thenReturn(Map.of("Innodb_data_fsyncs", 42L))
                .thenThrow(denied)
                .thenReturn(Map.of("Innodb_data_fsyncs", 53L));
        when(jdbc.queryForList(contains("file_summary_by_event_name")))
                .thenReturn(List.of(io))
                .thenThrow(denied)
                .thenReturn(List.of());
        when(jdbc.queryForList(contains("events_waits_current")))
                .thenThrow(denied)
                .thenReturn(List.of())
                .thenReturn(List.of(session));
        var diagnostics = new QueuedLoadDiagnostics(jdbc);
        for (int i = 0; i < 3; i++) diagnostics.sampleDatabase(os);
        var report = diagnostics.databaseReport();
        assertThat(report)
                .containsEntry("lockSampleFailures", 1)
                .containsEntry("lockSampleError", "SQLException code=1142")
                .containsEntry("resourceSampleFailures", 1)
                .containsEntry("fileIoSampleFailures", 1)
                .containsEntry("sessionSampleFailures", 1)
                .containsEntry("lockSamples", List.of(wait));
        assertThat(report.toString()).doesNotContain("private");
        assertThat((List<?>) report.get("resourceSamples")).hasSize(2);
        var ticks = (List<?>) report.get("mysqlSampleTimeline");
        assertThat(ticks).hasSize(3);
        for (Object sample : ticks) {
            var tick = (Map<?, ?>) sample;
            long lockStart = (long) tick.get("lockStartNanos"),
                    lockEnd = (long) tick.get("lockEndNanos");
            long sessionStart = (long) tick.get("sessionStartNanos"),
                    sessionEnd = (long) tick.get("sessionEndNanos");
            assertThat(lockEnd).isGreaterThanOrEqualTo(lockStart);
            assertThat(sessionStart).isGreaterThanOrEqualTo(lockEnd);
            assertThat(sessionEnd).isGreaterThanOrEqualTo(sessionStart);
            assertThat(tick.get("lockQueryMs")).isEqualTo((lockEnd - lockStart) / 1_000_000.0);
            assertThat(tick.get("sessionQueryMs"))
                    .isEqualTo((sessionEnd - sessionStart) / 1_000_000.0);
        }
        var first = (Map<?, ?>) ticks.getFirst();
        assertThat(first.get("mode")).isEqualTo("FULL");
        assertThat(first.get("lockRows")).isNull();
        assertThat(first.get("sessionError")).isEqualTo("SQLException code=1142");
        assertThat(first.get("sessions")).isNull();
        assertThat(first.get("logFileIo")).isEqualTo(List.of(io));
        assertThat(first.get("intervalMs")).isNull();
        var second = (Map<?, ?>) ticks.get(1);
        assertThat(second.get("lockRows")).isEqualTo(0);
        assertThat(second.get("sessions")).isEqualTo(List.of());
        assertThat(second.get("resourceError")).isEqualTo("SQLException code=1142");
        assertThat(second.get("fileIoError")).isEqualTo("SQLException code=1142");
        var last = (Map<?, ?>) ticks.getLast();
        assertThat(last.get("lockRows")).isEqualTo(1);
        assertThat(last.get("sessionError")).isNull();
        assertThat(last.get("sessions")).isEqualTo(List.of(session));
        assertThat(last.get("logFileIo")).isEqualTo(List.of());
        assertThat((double) last.get("intervalMs")).isNotNegative();
        assertThat((double) last.get("durationMs")).isNotNegative();
        assertThat((long) last.get("driverStartEpochMs")).isPositive();
        assertThat((long) last.get("driverEndEpochMs")).isPositive();
    }
}
