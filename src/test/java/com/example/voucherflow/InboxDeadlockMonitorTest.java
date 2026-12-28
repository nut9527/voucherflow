package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.example.voucherflow.InnodbDeadlockEvidence.Report;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.springframework.dao.PermissionDeniedDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.ResultSetExtractor;

class InboxDeadlockMonitorTest {
    @Test
    void excludesBaselineAndDoesNotInventCyclesOverwrittenBetweenPolls() {
        var jdbc = mock(JdbcTemplate.class);
        when(jdbc.queryForObject(InboxDeadlockMonitor.COUNT, Long.class))
                .thenReturn(7L, 7L, 10L, 11L);
        var partial = new Report("2026-12-14 10:00:00", null, false, List.of());
        when(jdbc.query(
                        eq(InboxDeadlockMonitor.STATUS),
                        ArgumentMatchers.<ResultSetExtractor<Report>>any()))
                .thenReturn(partial);
        var monitor = new InboxDeadlockMonitor(jdbc);
        monitor.sample();
        monitor.sample();
        var evidence = monitor.finish();
        assertThat(evidence.countIncrease()).isEqualTo(4);
        assertThat(evidence.statusReads()).isEqualTo(2);
        assertThat(evidence.captures()).hasSize(1);
        assertThat(evidence.completeCycles()).isZero();
        assertThat(evidence.unseen()).isEqualTo(3);
    }

    @Test
    void countsFailuresAndResetsWithoutStoringServerMessages() {
        var jdbc = mock(JdbcTemplate.class);
        var denied = new PermissionDeniedDataAccessException("sensitive test data", null);
        when(jdbc.queryForObject(InboxDeadlockMonitor.COUNT, Long.class))
                .thenReturn(5L)
                .thenThrow(denied)
                .thenReturn(0L, 1L);
        when(jdbc.query(
                        eq(InboxDeadlockMonitor.STATUS),
                        ArgumentMatchers.<ResultSetExtractor<Report>>any()))
                .thenThrow(denied);
        var monitor = new InboxDeadlockMonitor(jdbc);
        monitor.sample();
        monitor.sample();
        var evidence = monitor.finish();
        assertThat(evidence.resets()).isOne();
        assertThat(evidence.failures()).isEqualTo(2);
        assertThat(evidence.unseen()).isOne();
        assertThat(evidence.toString()).doesNotContain("sensitive");
    }
}
