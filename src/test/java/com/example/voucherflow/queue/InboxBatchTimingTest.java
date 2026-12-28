package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.mysql.cj.jdbc.JdbcConnection;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import vfload.InboxTimingProbe;

class InboxBatchTimingTest {
    private static final String CLAIM = "68a9cf20-56e1-3a6b-824e-d1458307ef79";
    private final Logger log = (Logger) LoggerFactory.getLogger("vf.load.inboxBatch");
    private final Level previous = log.getLevel();
    private final ListAppender<ILoggingEvent> records = new ListAppender<>();

    @BeforeEach
    void capture() {
        records.start();
        log.addAppender(records);
        log.setLevel(Level.DEBUG);
    }

    @AfterEach
    void restore() {
        log.detachAppender(records);
        records.stop();
        log.setLevel(previous);
    }

    @Test
    void leavesConnectionsUnwrappedOutsideDiagnostics() {
        var handle = mock(Connection.class);
        assertThat(InboxTimingProbe.observe(handle)).isSameAs(handle);
        log.setLevel(Level.INFO);
        try (var timing = InboxBatchTiming.start()) {
            assertThat(timing).isNull();
            assertThat(InboxTimingProbe.observe(handle)).isSameAs(handle);
        }
        assertThat(records.list).isEmpty();
    }

    @Test
    void readsRemainingDepthOnceAndOnlyWithDiagnosticsEnabled() {
        var disabled = mock(Queue.class);
        log.setLevel(Level.INFO);
        assertThat(InboxBatchTiming.take(disabled)).isNull();
        verifyNoInteractions(disabled);
        log.setLevel(Level.DEBUG);
        var queue = new ArrayDeque<>(List.of(1, 2, 3));
        queue.poll();
        long before = System.nanoTime();
        var take = InboxBatchTiming.take(queue);
        long after = System.nanoTime();
        queue.clear();
        assertThat(take.depth()).isEqualTo(2);
        assertThat(take.takenNanos()).isBetween(before, after);
    }

    @Test
    void measuresTheThreeJdbcCallsWithinFinish() throws SQLException {
        var handle = mock(Connection.class);
        var mysql = mock(JdbcConnection.class);
        when(handle.unwrap(JdbcConnection.class)).thenReturn(mysql);
        when(mysql.getId()).thenReturn(12345L);
        var timing = InboxBatchTiming.start();
        try (timing;
                var connection = InboxTimingProbe.observe(handle)) {
            connection.setAutoCommit(false);
            timing.began();
            timing.beforeCommit();
            connection.commit();
            connection.setAutoCommit(true);
        }
        timing.committed();
        timing.write(7, 1, "ok", 1, "42", CLAIM, new InboxBatchTiming.Take(123, 4));
        verify(handle).commit();
        verify(handle).setAutoCommit(true);
        verify(handle).close();
        assertThat(InboxBatchTiming.current()).isNull();
        assertThat(records.list).hasSize(1);
        var message = records.list.getFirst().getFormattedMessage();
        var fields = message.substring(message.indexOf("VF_INBOX_BATCH ")).split(" ");
        assertThat(fields).hasSize(31).containsSequence(CLAIM, "take", "123", "4");
        assertThat(fields)
                .containsSequence("42", "trace", Thread.currentThread().getName(), "12345", "-1");
        long commit = Long.parseLong(fields[14]);
        long restore = Long.parseLong(fields[15]);
        long close = Long.parseLong(fields[16]);
        assertThat(Math.min(commit, Math.min(restore, close))).isNotNegative();
        assertThat(Long.parseLong(fields[12])).isGreaterThanOrEqualTo(commit + restore + close);
        assertThat(Long.parseLong(fields[23])).isGreaterThanOrEqualTo(Long.parseLong(fields[22]));
        assertThat(Long.parseLong(fields[24]))
                .isGreaterThanOrEqualTo(Long.parseLong(fields[23]) + commit);
        assertThat(Long.parseLong(fields[25]))
                .isGreaterThanOrEqualTo(Long.parseLong(fields[24]) + restore);
        assertThat(Long.parseLong(fields[13]))
                .isGreaterThanOrEqualTo(Long.parseLong(fields[25]) + close);
    }

    @Test
    void timeoutOnlyLogsTheReceiptIdAndWithdrawalInDiagnostics() {
        var id = java.util.UUID.fromString(CLAIM);
        InboxBatchTiming.timeout(id, true);
        InboxBatchTiming.timeout(id, false);
        log.setLevel(Level.INFO);
        InboxBatchTiming.timeout(id, true);
        assertThat(records.list).hasSize(2);
        assertThat(records.list.getFirst().getFormattedMessage())
                .matches("VF_INBOX_TIMEOUT \\d+ " + CLAIM + " true");
        assertThat(records.list.getLast().getFormattedMessage())
                .matches("VF_INBOX_TIMEOUT \\d+ " + CLAIM + " false");
    }

    @Test
    void propagatesOriginalSqlFailureAndIsolatesTheNextAttempt() throws SQLException {
        var failure = new SQLException("commit failed", "40001", 1213);
        var handle = mock(Connection.class);
        when(handle.unwrap(JdbcConnection.class))
                .thenThrow(new SQLException("no driver connection"));
        doThrow(failure).when(handle).commit();
        assertThatThrownBy(
                        () -> {
                            try (var first = InboxBatchTiming.start();
                                    var connection = InboxTimingProbe.observe(handle)) {
                                first.beforeCommit();
                                connection.commit();
                            }
                        })
                .isSameAs(failure);
        verify(handle).close();
        assertThat(InboxBatchTiming.current()).isNull();
        var retry = InboxBatchTiming.start();
        try (retry;
                var connection = InboxTimingProbe.observe(mock(Connection.class))) {
            connection.setAutoCommit(false);
            connection.rollback();
        }
        retry.write(7, 2, "error", 1, "42", CLAIM, null);
        assertThat(records.list.getFirst().getFormattedMessage())
                .matches(".* -1 -1 [0-9]+ 42 trace \\S+ -1 .* take -1 -1 -?\\d+");
    }
}
