package com.example.voucherflow.queue;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.infrastructure.RocketMqRuntime;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

/** 固定暂停 Broker 回执，单独测同一入口的同号并发对真实主库产生的额外访问。 */
class BrokerSendContentionIT extends MySqlIntegrationTest {
    @Autowired ClaimQueueProperties config;
    @Autowired ObjectMapper json;
    @Autowired ClaimQueueGateway springGateway;
    @MockitoBean RocketMqRuntime producer;
    @MockitoBean ClaimQueueBudget reservations;
    @MockitoBean ClaimTickets ticketService;

    @Test
    @Timeout(35)
    void expiredLocalAndDatabaseLeasesAllowRetryDespiteStalledSender(
            @Autowired BrokerClaimAdmissions admissions, @Autowired MeterRegistry metrics) throws Exception {
        long campaign = 804010, owner = 1000;
        var id = ClaimCommand.idFor(campaign, owner);
        var now = new AtomicLong(System.currentTimeMillis());
        var clock = mock(Clock.class);
        when(clock.millis()).thenAnswer(call -> now.get());
        when(clock.instant()).thenAnswer(call -> Instant.ofEpochMilli(now.get()));
        var beans = new StaticListableBeanFactory();
        beans.addBean("sender", producer);
        var gateway = new ClaimQueueGateway(beans.getBeanProvider(RocketMqRuntime.class), admissions,
                reservations, ticketService, mock(ClaimPollDelay.class), clock, metrics, false);
        var sending = new CountDownLatch(1);
        var failFirst = new CountDownLatch(1);
        var sends = new AtomicInteger();
        var failure = new BusinessException(ErrorCode.RESULT_UNKNOWN);
        when(producer.ready()).thenReturn(true);
        when(reservations.reserveForSubmit(campaign, id)).thenReturn(Optional.of("reserved"));
        when(ticketService.sign(id, owner)).thenReturn("test-only");
        doAnswer(call -> {
            if (sends.incrementAndGet() == 1) {
                sending.countDown();
                assertThat(failFirst.await(15, SECONDS)).isTrue();
                throw failure;
            }
            // 新发送必须已从主库取得有效租约。
            assertThat(jdbc.queryForObject("""
                    SELECT COUNT(*) FROM broker_claim_admissions WHERE claim_id=? AND confirmed_at IS NULL
                      AND sending_token IS NOT NULL AND sending_until>UTC_TIMESTAMP(3)
                    """, Integer.class, id.toString())).isOne();
            return null;
        }).when(producer).send(any(ClaimCommand.class));
        var confirmation = """
                SELECT confirmed_at FROM broker_claim_admissions
                WHERE claim_id=? AND sending_token IS NULL AND sending_until IS NULL
                """;
        String confirmedAt;
        try (var executor = Executors.newSingleThreadExecutor()) {
            var first = executor.submit(() -> gateway.submit(campaign, owner, ClaimCommand.COUNTER));
            try {
                assertThat(sending.await(10, SECONDS)).isTrue();
                // 分别推进应用时钟和这条测试记录的租约，避免依赖真实等待。
                now.addAndGet(config.requestTimeout().multipliedBy(3).toMillis() + 1);
                assertThat(jdbc.update("""
                        UPDATE broker_claim_admissions SET sending_until=UTC_TIMESTAMP(3)-INTERVAL 1 SECOND
                        WHERE claim_id=? AND sending_token IS NOT NULL AND confirmed_at IS NULL
                        """, id.toString())).isOne();
                var retry = gateway.submit(campaign, owner, ClaimCommand.COUNTER);
                assertThat(retry.receipt().claimId()).isEqualTo(id.toString());
                confirmedAt = jdbc.queryForObject(confirmation, String.class, id.toString());
                assertThat(confirmedAt).isNotNull();
            } finally {
                failFirst.countDown();
            }
            assertThatThrownBy(() -> first.get(10, SECONDS))
                    .isInstanceOfSatisfying(ExecutionException.class, ex -> assertThat(ex.getCause()).isSameAs(failure));
        }
        assertThat(sends.get()).isEqualTo(2);
        assertThat(jdbc.queryForObject(confirmation, String.class, id.toString())).isEqualTo(confirmedAt);
    }

    @Test
    void rejectsCallerTransactionBeforeReservationOrIntent(@Autowired TransactionTemplate transactions) {
        long campaign = 804009, owner = 999;
        var id = ClaimCommand.idFor(campaign, owner);
        when(producer.ready()).thenReturn(true);
        transactions.executeWithoutResult(status -> {
            assertThat(TransactionSynchronizationManager.isSynchronizationActive()).isTrue();
            assertThatThrownBy(() -> springGateway.submit(campaign, owner, ClaimCommand.COUNTER))
                    .isInstanceOf(IllegalStateException.class);
            verifyNoInteractions(reservations, ticketService);
            // 在调用方事务结束前检查，避免回滚掩盖未提交的发送意向。
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM broker_claim_admissions WHERE claim_id=?",
                    Integer.class, id.toString())).isZero();
        });
    }

    @Test
    @Timeout(35)
    void waitingForBrokerAckDoesNotPinPrimaryConnection() throws Exception {
        long campaign = 804006, owner = 998;
        var id = ClaimCommand.idFor(campaign, owner);
        var sending = new CountDownLatch(1);
        var ack = new CountDownLatch(1);
        var synchronization = new AtomicBoolean();
        var transaction = new AtomicBoolean();
        var bound = new AtomicBoolean();
        var source = jdbc.getDataSource();
        var pool = source.unwrap(HikariDataSource.class).getHikariPoolMXBean();
        when(producer.ready()).thenReturn(true);
        when(reservations.reserveForSubmit(campaign, id)).thenReturn(Optional.of("reserved"));
        when(ticketService.sign(id, owner)).thenReturn("test-only");
        doAnswer(call -> {
            // 事务同步状态属于请求线程，必须在进入发送时采集。
            synchronization.set(TransactionSynchronizationManager.isSynchronizationActive());
            transaction.set(TransactionSynchronizationManager.isActualTransactionActive());
            bound.set(TransactionSynchronizationManager.hasResource(source));
            sending.countDown();
            assertThat(ack.await(15, SECONDS)).isTrue();
            return null;
        }).when(producer).send(any(ClaimCommand.class));
        int before = pool.getActiveConnections();
        int during;
        try (var executor = Executors.newSingleThreadExecutor()) {
            var result = executor.submit(() -> springGateway.submit(campaign, owner, ClaimCommand.COUNTER));
            try {
                assertThat(sending.await(10, SECONDS)).isTrue();
                during = pool.getActiveConnections();
            } finally {
                ack.countDown();
            }
            assertThat(result.get(10, SECONDS).receipt().claimId()).isEqualTo(id.toString());
        }
        int after = pool.getActiveConnections();
        var confirmed = jdbc.queryForObject("""
                SELECT COUNT(*) FROM broker_claim_admissions
                WHERE claim_id=? AND confirmed_at IS NOT NULL AND sending_token IS NULL AND sending_until IS NULL
                """, Integer.class, id.toString());
        var directory = Files.createDirectories(Path.of("target/broker-send-contention"));
        Files.writeString(directory.resolve("pinned.json"), json.writerWithDefaultPrettyPrinter().writeValueAsString(
                Map.of("springProxy", AopUtils.isAopProxy(springGateway), "synchronizationDuringAck", synchronization.get(),
                        "transactionDuringAck", transaction.get(), "connectionBoundDuringAck", bound.get(),
                        "activePoolBefore", before, "activePoolDuringAck", during, "activePoolAfter", after,
                        "confirmedRows", confirmed)));
        assertThat(confirmed).isOne();
        assertThat(transaction.get()).isFalse();
        // 池级读数可能包含后台任务，回归断言仅针对当前请求线程。
        assertThat(bound.get()).as("primary connection bound while waiting for broker ACK").isFalse();
    }

    @Test
    @Timeout(40)
    void duplicateRequestsWhileSendingDoNotRepeatJournalWork() throws Exception {
        long campaign = 804005, owner = 997;
        var id = ClaimCommand.idFor(campaign, owner);
        int duplicates = 16;
        var borrows = new AtomicInteger();
        var begins = new AtomicInteger();
        var sends = new AtomicInteger();
        var committed = new AtomicBoolean();
        var premature = new AtomicInteger();
        // 只包裹受理清单的 JdbcTemplate，排除容器健康检查及测试断言自己的查询。
        var source = new DelegatingDataSource(jdbc.getDataSource()) {
            @Override
            public Connection getConnection() throws SQLException {
                var connection = super.getConnection();
                borrows.incrementAndGet();
                return connection;
            }
        };
        var metrics = new SimpleMeterRegistry();
        var admissions = new BrokerClaimAdmissions(new JdbcTemplate(source), config, metrics) {
            @Override
            Action begin(ClaimCommand command, UUID token) {
                begins.incrementAndGet();
                return super.begin(command, token);
            }

            @Override
            void confirm(UUID claim) {
                super.confirm(claim);
                committed.set(true);
            }
        };
        var sending = new CountDownLatch(1);
        var ack = new CountDownLatch(1);
        var sender = mock(RocketMqRuntime.class);
        when(sender.ready()).thenReturn(true);
        doAnswer(call -> {
            sends.incrementAndGet();
            sending.countDown();
            assertThat(ack.await(15, SECONDS)).isTrue();
            return null;
        }).when(sender).send(any(ClaimCommand.class));
        var beans = new StaticListableBeanFactory();
        beans.addBean("sender", sender);
        var budget = mock(ClaimQueueBudget.class);
        // 对应 claim-queue.lua 中尚未确认、仍在租期内的同一预约。
        when(budget.reserveForSubmit(campaign, id)).thenReturn(Optional.of("reserved"));
        var tickets = mock(ClaimTickets.class);
        when(tickets.sign(id, owner)).thenReturn("test-only");
        var requests = new ArrayList<Future<String>>();
        var started = new CountDownLatch(duplicates);
        var finished = new CountDownLatch(duplicates);
        int unknown = 0;
        try (var executor = Executors.newFixedThreadPool(duplicates + 1)) {
            var gateway = new ClaimQueueGateway(beans.getBeanProvider(RocketMqRuntime.class), admissions, budget,
                    tickets, mock(ClaimPollDelay.class), Clock.systemUTC(), metrics, false);
            var first = executor.submit(() -> gateway.submit(campaign, owner, ClaimCommand.COUNTER));
            try {
                assertThat(sending.await(10, SECONDS)).isTrue();
                for (int i = 0; i < duplicates; i++) {
                    requests.add(executor.submit(() -> {
                        started.countDown();
                        try {
                            var result = gateway.submit(campaign, owner, ClaimCommand.COUNTER);
                            if (!committed.get()) premature.incrementAndGet();
                            return result.receipt().claimId();
                        } catch (BusinessException ex) {
                            if (ex.code() != ErrorCode.RESULT_UNKNOWN) throw ex;
                            return null;
                        } finally {
                            finished.countDown();
                        }
                    }));
                }
                assertThat(started.await(5, SECONDS)).isTrue();
                // 后到者可以立即返回结果未知，也可以等待首个发送提交后共享回执。
                finished.await(1500, MILLISECONDS);
            } finally {
                ack.countDown();
            }
            assertThat(first.get(10, SECONDS).receipt().claimId()).isEqualTo(id.toString());
            for (var request : requests) {
                String receipt = request.get(10, SECONDS);
                if (receipt == null) unknown++;
                else assertThat(receipt).isEqualTo(id.toString());
            }
        } finally {
            metrics.close();
        }
        var confirmed = jdbc.queryForObject("""
                SELECT COUNT(*) FROM broker_claim_admissions
                WHERE claim_id=? AND confirmed_at IS NOT NULL AND sending_token IS NULL AND sending_until IS NULL
                """, Integer.class, id.toString());
        var directory = Files.createDirectories(Path.of("target/broker-send-contention"));
        Files.writeString(directory.resolve("result.json"), json.writerWithDefaultPrettyPrinter().writeValueAsString(
                Map.of("requests", duplicates + 1, "beginCalls", begins.get(), "journalBorrows", borrows.get(),
                        "sends", sends.get(), "confirmedRows", confirmed, "unknown", unknown,
                        "prematureReceipts", premature.get(), "sameReceipts", duplicates + 1 - unknown)));
        assertThat(premature.get()).isZero();
        assertThat(confirmed).isOne();
        assertThat(sends.get()).isOne();
        assertThat(begins.get()).isOne();
        assertThat(borrows.get()).as("one intent and one durable confirmation").isEqualTo(2);
    }
}
