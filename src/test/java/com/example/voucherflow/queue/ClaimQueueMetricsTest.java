package com.example.voucherflow.queue;

import static com.example.voucherflow.campaign.model.ClaimDispatch.BROKER;
import static com.example.voucherflow.campaign.model.ClaimDispatch.SQL_INBOX;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.issuance.ClaimService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

class ClaimQueueMetricsTest {
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    private final JdbcTemplate jdbc = mock(JdbcTemplate.class);
    private final ClaimQueueProperties queue =
            new ClaimQueueProperties(
                    true,
                    false,
                    "",
                    false,
                    "",
                    "",
                    "x".repeat(32),
                    1,
                    80,
                    80,
                    Duration.ofSeconds(7),
                    Duration.ofSeconds(3));
    private final ClaimFeedbackProperties feedback =
            new ClaimFeedbackProperties(ClaimFeedbackProperties.Mode.ENFORCE, Set.of(), 300);

    @Test
    void feedbackReportsOnlyBrokerDecisionsEvenWhenBothChannelsUseStockUnits() {
        var deltas = new ArrayList<String>();
        when(redis.execute(
                        ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(Object[].class)))
                .thenAnswer(
                        call -> {
                            deltas.add(call.getArgument(2, String.class));
                            return List.of(100L, 3L, 0L, 0L);
                        });
        var sampler = new ClaimCapacityFeedback(redis, feedback, queue, metrics);
        var transactions = mock(PlatformTransactionManager.class);
        when(transactions.getTransaction(any())).thenReturn(mock(SimpleTransactionStatus.class));
        var claims = mock(ClaimService.class);
        when(claims.createForUserInCurrentTransaction(1, 9))
                .thenThrow(new BusinessException(ErrorCode.OUT_OF_STOCK));
        var decisions =
                new ClaimDecisions(
                        jdbc,
                        new TransactionTemplate(transactions),
                        claims,
                        null,
                        queue,
                        Clock.systemUTC(),
                        metrics,
                        null,
                        mock(ClaimStatusCache.class),
                        mock(ClaimResultSignals.class),
                        null,
                        null);
        var start = Instant.now().minusSeconds(1);
        decisions.process(new ClaimCommand(1, 9, start));
        decisions.publishCommittedBatch(
                BROKER,
                List.of(
                        new ClaimCommand(2, 1, start, ClaimCommand.UNIT_POOL),
                        new ClaimCommand(2, 2, start, ClaimCommand.UNIT_POOL)));
        decisions.publishCommittedBatch(
                SQL_INBOX, List.of(new ClaimCommand(3, 1, start, ClaimCommand.UNIT_POOL)));
        sampler.sample();
        decisions.recordCommittedBatch(
                SQL_INBOX, List.of(new ClaimCommand(3, 2, start, ClaimCommand.UNIT_POOL)));
        sampler.sample();
        assertThat(deltas).containsExactly("3", "0");
        assertThat(
                        metrics.get("vf.claim.channel.committed")
                                .tag("dispatch", "BROKER")
                                .counter()
                                .count())
                .isEqualTo(3);
        assertThat(
                        metrics.get("vf.claim.channel.committed")
                                .tag("dispatch", "SQL_INBOX")
                                .counter()
                                .count())
                .isEqualTo(2);
        assertThat(metrics.get("vf.claim.queue.decision.time").timer().count()).isEqualTo(5);
    }

    @Test
    void dedicatedSqlPeersDoNotPollBrokerFeedback() {
        for (String role : List.of("worker", "hot")) {
            new ClaimCapacityFeedback(redis, feedback, queue, metrics, role).sample();
        }
        verifyNoInteractions(redis);
    }

    @Test
    void unavailableSqlLeavesBrokerSampleAndLegacyGaugesIntact() {
        when(jdbc.queryForObject(anyString(), any(RowMapper.class)))
                .thenThrow(new DataAccessResourceFailureException("offline"));
        when(redis.execute(
                        ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(Object[].class)))
                .thenReturn(List.of(13L, 1_250L));
        var sampler = new ClaimQueueMetrics(redis, jdbc, metrics, queue, true, false);
        sampler.refresh();
        assertThat(metrics.get("vf.claim.queue.pending").gauge().value()).isEqualTo(13);
        assertThat(metrics.get("vf.claim.queue.oldest.pending.seconds").gauge().value())
                .isEqualTo(1.25);
        assertThat(
                        metrics.get("vf.claim.channel.pending")
                                .tag("dispatch", "BROKER")
                                .gauge()
                                .value())
                .isEqualTo(13);
        assertThat(
                        metrics.get("vf.claim.channel.oldest.pending.seconds")
                                .tag("dispatch", "BROKER")
                                .gauge()
                                .value())
                .isEqualTo(1.25);
        assertThat(
                        metrics.get("vf.claim.channel.pending")
                                .tag("dispatch", "SQL_INBOX")
                                .gauge()
                                .value())
                .isNaN();
        assertThat(
                        metrics.get("vf.claim.channel.oldest.pending.seconds")
                                .tag("dispatch", "SQL_INBOX")
                                .gauge()
                                .value())
                .isNaN();
    }
}
