package com.example.voucherflow.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.protection.AdmissionException;
import com.example.voucherflow.protection.DirectClaimConcurrency;
import com.mysql.cj.jdbc.JdbcConnection;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.sql.Connection;
import java.sql.SQLException;
import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.mapping.MappedStatement;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.TransactionExecution;

class DirectClaimTimingTest {
    private final Logger log = (Logger) LoggerFactory.getLogger("vf.load.directClaim");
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

    private String stages(int pair) {
        String summary = records.list.get(pair * 2).getFormattedMessage();
        String detail = records.list.get(pair * 2 + 1).getFormattedMessage();
        String prefix = summary.replace("VF_DIRECT_CLAIM ", "VF_DIRECT_STAGE_NS ") + " ";
        assertThat(detail).startsWith(prefix);
        return detail.substring(prefix.length());
    }

    @Test
    void diagnosticsAreOptInAndReleaseRequestStateOnAllExits() {
        var permits = new DirectClaimConcurrency(true, 1, 0, new SimpleMeterRegistry());
        log.setLevel(Level.INFO);
        DirectClaimTiming.observe(
                FulfillmentMode.LOCAL,
                () -> {
                    assertThat(DirectClaimTiming.current()).isNull();
                    return 1;
                });
        assertThat(records.list).isEmpty();

        log.setLevel(Level.DEBUG);
        permits.execute(
                () -> {
                    assertThatThrownBy(
                                    () ->
                                            DirectClaimTiming.observe(
                                                    FulfillmentMode.SUPPLIER,
                                                    () -> permits.execute(() -> 1)))
                            .isInstanceOf(AdmissionException.class);
                    return 2;
                });
        assertThat(DirectClaimTiming.current()).isNull();
        assertThatThrownBy(
                        () ->
                                DirectClaimTiming.observe(
                                        FulfillmentMode.LOCAL,
                                        () ->
                                                permits.execute(
                                                        () -> {
                                                            throw new IllegalStateException(
                                                                    "simulated failure");
                                                        })))
                .isInstanceOf(IllegalStateException.class);
        assertThat(DirectClaimTiming.current()).isNull();
        int value =
                DirectClaimTiming.observe(
                        FulfillmentMode.LOCAL,
                        () ->
                                permits.execute(
                                        () -> {
                                            var timing = DirectClaimTiming.current();
                                            timing.borrowed(7);
                                            timing.transaction(30);
                                            timing.borrowed(8);
                                            timing.transaction(40);
                                            return 42;
                                        }));
        assertThat(value).isEqualTo(42);
        assertThat(DirectClaimTiming.current()).isNull();
        assertThat(records.list).hasSize(6);
        assertThat(records.list.get(0).getFormattedMessage())
                .matches("VF_DIRECT_CLAIM [0-9]+ supplier rejected [0-9]+ 0 0 0 0 0");
        assertThat(records.list.get(2).getFormattedMessage())
                .matches("VF_DIRECT_CLAIM [0-9]+ direct error [0-9]+ [0-9]+ 0 0 0 0");
        assertThat(records.list.get(4).getFormattedMessage())
                .matches("VF_DIRECT_CLAIM [0-9]+ direct ok [0-9]+ [0-9]+ 15 70 2 2");
        for (int pair = 0; pair < 3; pair++) {
            assertThat(stages(pair)).isEqualTo("-1 -1 0 0 0 0 0 0 0 0 0 0 -1");
        }
    }

    @Test
    void retainsFirstConnectionAndPoolPeaksAcrossAttemptsAndTimesMappedUpdatesAndCommit()
            throws SQLException {
        var physical = mock(JdbcConnection.class);
        var first = mock(Connection.class);
        var second = mock(Connection.class);
        when(first.isWrapperFor(JdbcConnection.class)).thenReturn(true);
        when(first.unwrap(JdbcConnection.class)).thenReturn(physical);
        when(physical.getId()).thenReturn(57L);
        var probe = new DirectClaimStageProbe();
        var executor = (Executor) probe.plugin(mock(Executor.class));
        var statement = mock(MappedStatement.class);
        when(statement.getId()).thenReturn("a.b.OrderMapper.insert");
        var tx = mock(TransactionExecution.class);

        DirectClaimTiming.observe(
                FulfillmentMode.LOCAL,
                () -> {
                    var timing = DirectClaimTiming.current();
                    timing.pool(7, 0);
                    timing.borrowed(5);
                    timing.firstConnection(first);
                    timing.statement("a.b.CampaignMapper.shareForDirectClaim", 17);
                    timing.statement("a.b.InventoryMapper.issueLocal", 11);
                    timing.transaction(20);
                    timing.pool(6, 2);
                    timing.borrowed(7);
                    timing.firstConnection(second);
                    verifyNoInteractions(second);
                    timing.statement("a.b.InventoryMapper.issueLocal", 13);
                    try {
                        executor.update(statement, null);
                        probe.beforeCommit(tx);
                        second.commit();
                        probe.afterCommit(tx, null);
                    } catch (SQLException ex) {
                        throw new AssertionError(ex);
                    }
                    timing.transaction(25);
                    return 1;
                });
        assertThat(records.list).hasSize(2);
        assertThat(stages(0)).matches("7 2 17 0 24 [1-9][0-9]* 0 0 0 0 [1-9][0-9]* [0-9]+ 57");
    }
}
