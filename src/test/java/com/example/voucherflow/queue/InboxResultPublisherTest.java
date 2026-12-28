package com.example.voucherflow.queue;

import static com.example.voucherflow.campaign.model.ClaimDispatch.SQL_INBOX;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

class InboxResultPublisherTest {
    private final ClaimDecisions decisions = mock(ClaimDecisions.class);
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();

    private List<ClaimCommand> batch(long user) {
        return List.of(new ClaimCommand(1, user, Instant.EPOCH, ClaimCommand.UNIT_POOL));
    }

    @Test
    void commitsRecordedOnWorkerBeforeDispatchAndOverflowUsesCaller() throws Exception {
        var busy = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        var published = new ConcurrentLinkedQueue<ClaimCommand>();
        var worker = Thread.currentThread();
        doAnswer(
                        invocation -> {
                            assertThat(Thread.currentThread()).isSameAs(worker);
                            return null;
                        })
                .when(decisions)
                .recordCommittedBatch(eq(SQL_INBOX), anyList());
        doAnswer(
                        invocation -> {
                            List<ClaimCommand> commands = invocation.getArgument(0);
                            if (commands.equals(batch(1))) {
                                busy.countDown();
                                if (!resume.await(5, TimeUnit.SECONDS))
                                    return ClaimResultSignals.Publication.FAILED;
                            }
                            if (commands.equals(batch(66)))
                                assertThat(Thread.currentThread()).isSameAs(worker);
                            published.addAll(commands);
                            return ClaimResultSignals.Publication.PUBLISHED;
                        })
                .when(decisions)
                .publishResults(anyList());

        var publisher = new InboxResultPublisher(decisions, metrics);
        try {
            publisher.committed(batch(1));
            assertThat(busy.await(3, TimeUnit.SECONDS)).isTrue();
            verify(decisions).recordCommittedBatch(SQL_INBOX, batch(1));
            for (int i = 2; i <= 66; i++) publisher.committed(batch(i));
            assertThat(published).containsExactlyElementsOf(batch(66));
            assertThat(metrics.get("vf.claim.inbox.publish.synchronous").counter().count())
                    .isEqualTo(1);
        } finally {
            resume.countDown();
            publisher.stop();
        }
        assertThat(published)
                .containsExactlyInAnyOrderElementsOf(
                        LongStream.rangeClosed(1, 66).mapToObj(i -> batch(i).getFirst()).toList());
        verify(decisions)
                .publishResults(
                        LongStream.rangeClosed(2, 5).mapToObj(i -> batch(i).getFirst()).toList());
    }

    @Test
    void failedNotificationDoesNotRepeatTheDecisionOrKillTheConsumer() {
        doThrow(new IllegalStateException("publication failed"))
                .when(decisions)
                .publishResults(batch(1));
        when(decisions.publishResults(batch(2)))
                .thenReturn(ClaimResultSignals.Publication.PUBLISHED);
        var publisher = new InboxResultPublisher(decisions, metrics);
        try {
            publisher.committed(batch(1));
            verify(decisions, timeout(3000)).publishResults(batch(1));
            publisher.committed(batch(2));
            verify(decisions, timeout(3000)).publishResults(batch(2));
            assertThat(metrics.get("vf.claim.inbox.publish.errors").counter().count()).isEqualTo(1);
            verify(decisions).recordCommittedBatch(SQL_INBOX, batch(1));
        } finally {
            publisher.stop();
        }
    }

    @Test
    void caughtRedisFailureWakesLocalWaiterButDoesNotReportCrossInstancePublication() {
        var redis = mock(StringRedisTemplate.class);
        when(redis.execute(
                        ArgumentMatchers.<RedisScript<Long>>any(), anyList(), any(Object[].class)))
                .thenThrow(new DataAccessResourceFailureException("offline"));
        var waiters = new ClaimResultWaiters(2, metrics);
        var signals = new ClaimResultSignals(redis, waiters, true, metrics);
        var actual =
                new ClaimDecisions(
                        null,
                        new TransactionTemplate(mock(PlatformTransactionManager.class)),
                        null,
                        null,
                        null,
                        Clock.systemUTC(),
                        metrics,
                        null,
                        mock(ClaimStatusCache.class),
                        signals,
                        null,
                        null);
        var logger = (Logger) LoggerFactory.getLogger("vf.load.claimCommit");
        var previous = logger.getLevel();
        var logs = new ListAppender<ILoggingEvent>();
        logs.start();
        logger.addAppender(logs);
        logger.setLevel(Level.DEBUG);
        try (var local = waiters.register(batch(1).getFirst().claimId()).orElseThrow()) {
            var publisher = new InboxResultPublisher(actual, metrics);
            try {
                publisher.committed(batch(1));
            } finally {
                publisher.stop();
            }
            assertThat(local.signal()).isCompleted();
            assertThat(metrics.get("vf.claim.result.signal.publish.errors").counter().count())
                    .isEqualTo(1);
            assertThat(metrics.get("vf.claim.inbox.publish.errors").counter().count()).isEqualTo(1);
            assertThat(metrics.get("vf.claim.inbox.publish.time").timer().count()).isZero();
            assertThat(logs.list)
                    .extracting(ILoggingEvent::getFormattedMessage)
                    .anyMatch(line -> line.startsWith("VF_CLAIM_COMMITTED "))
                    .noneMatch(line -> line.startsWith("VF_INBOX_PUBLISHED "));
        } finally {
            logger.setLevel(previous);
            logger.detachAppender(logs);
            logs.stop();
        }
    }
}
