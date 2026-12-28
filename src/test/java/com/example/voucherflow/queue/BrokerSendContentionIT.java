package com.example.voucherflow.queue;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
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
            @Autowired BrokerClaimAdmissions admissions, @Autowired MeterRegistry metrics)
            throws Exception {
        long campaign = 804010, owner = 1000;
        var id = ClaimCommand.idFor(campaign, owner);
        var now = new AtomicLong(System.currentTimeMillis());
        var clock = mock(Clock.class);
        when(clock.millis()).thenAnswer(call -> now.get());
        when(clock.instant()).thenAnswer(call -> Instant.ofEpochMilli(now.get()));
        var beans = new StaticListableBeanFactory();
        beans.addBean("sender", producer);
        var gateway =
                new ClaimQueueGateway(
                        beans.getBeanProvider(RocketMqRuntime.class),
                        admissions,
                        reservations,
                        ticketService,
                        mock(ClaimPollDelay.class),
                        clock,
                        metrics,
                        false);
        var sending = new CountDownLatch(1);
        var failFirst = new CountDownLatch(1);
        var sends = new AtomicInteger();
        var failure = new BusinessException(ErrorCode.RESULT_UNKNOWN);
        when(producer.ready()).thenReturn(true);
        when(reservations.reserveForSubmit(campaign, id)).thenReturn(Optional.of("reserved"));
        when(ticketService.sign(id, owner)).thenReturn("test-only");
        doAnswer(
                        call -> {
                            if (sends.incrementAndGet() == 1) {
                                sending.countDown();
                                assertThat(failFirst.await(15, SECONDS)).isTrue();
                                throw failure;
                            }
                            // 新发送必须已从主库取得有效租约。
                            assertThat(
                                            jdbc.queryForObject(
                                                    """
                    SELECT COUNT(*) FROM broker_claim_admissions WHERE claim_id=? AND confirmed_at IS NULL
                      AND sending_token IS NOT NULL AND sending_until>UTC_TIMESTAMP(3)
                    """,
                                                    Integer.class,
                                                    id.toString()))
                                    .isOne();
                            return null;
                        })
                .when(producer)
                .send(any(ClaimCommand.class));
        var confirmation =
                """
                SELECT confirmed_at FROM broker_claim_admissions
                WHERE claim_id=? AND sending_token IS NULL AND sending_until IS NULL
                """;
        String confirmedAt;
        try (var executor = Executors.newSingleThreadExecutor()) {
            var first =
                    executor.submit(() -> gateway.submit(campaign, owner, ClaimCommand.COUNTER));
            try {
                assertThat(sending.await(10, SECONDS)).isTrue();
                // 分别推进应用时钟和这条测试记录的租约，避免依赖真实等待。
                now.addAndGet(config.requestTimeout().multipliedBy(3).toMillis() + 1);
                assertThat(
                                jdbc.update(
                                        """
                        UPDATE broker_claim_admissions SET sending_until=UTC_TIMESTAMP(3)-INTERVAL 1 SECOND
                        WHERE claim_id=? AND sending_token IS NOT NULL AND confirmed_at IS NULL
                        """,
                                        id.toString()))
                        .isOne();
                var retry = gateway.submit(campaign, owner, ClaimCommand.COUNTER);
                assertThat(retry.receipt().claimId()).isEqualTo(id.toString());
                confirmedAt = jdbc.queryForObject(confirmation, String.class, id.toString());
                assertThat(confirmedAt).isNotNull();
            } finally {
                failFirst.countDown();
            }
            assertThatThrownBy(() -> first.get(10, SECONDS))
                    .isInstanceOfSatisfying(
                            ExecutionException.class,
                            ex -> assertThat(ex.getCause()).isSameAs(failure));
        }
        assertThat(sends.get()).isEqualTo(2);
        assertThat(jdbc.queryForObject(confirmation, String.class, id.toString()))
                .isEqualTo(confirmedAt);
    }

    @Test
    @Timeout(35)
    void twoGatewaysStillArbitrateThroughThePrimaryJournal() throws Exception {
        long campaign = 804012, owner = 1001;
        var id = ClaimCommand.idFor(campaign, owner);
        var sending = new CountDownLatch(1);
        var ack = new CountDownLatch(1);
        when(producer.ready()).thenReturn(true);
        when(reservations.reserveForSubmit(campaign, id)).thenReturn(Optional.of("reserved"));
        when(ticketService.sign(id, owner)).thenReturn("test-only");
        doAnswer(
                        call -> {
                            sending.countDown();
                            assertThat(ack.await(15, SECONDS)).isTrue();
                            return null;
                        })
                .when(producer)
                .send(any(ClaimCommand.class));
        var beans = new StaticListableBeanFactory();
        beans.addBean("sender", producer);
        var metrics = new SimpleMeterRegistry();
        try (var executor = Executors.newSingleThreadExecutor()) {
            var other =
                    new ClaimQueueGateway(
                            beans.getBeanProvider(RocketMqRuntime.class),
                            new BrokerClaimAdmissions(jdbc, config, metrics),
                            reservations,
                            ticketService,
                            mock(ClaimPollDelay.class),
                            Clock.systemUTC(),
                            metrics,
                            false);
            var first =
                    executor.submit(
                            () -> springGateway.submit(campaign, owner, ClaimCommand.COUNTER));
            try {
                assertThat(sending.await(10, SECONDS)).isTrue();
                assertThatThrownBy(() -> other.submit(campaign, owner, ClaimCommand.COUNTER))
                        .isInstanceOfSatisfying(
                                BusinessException.class,
                                ex -> assertThat(ex.code()).isEqualTo(ErrorCode.RESULT_UNKNOWN));
                assertThat(other.inFlight()).isZero();
            } finally {
                ack.countDown();
            }
            var receipt = first.get(10, SECONDS).receipt();
            assertThat(other.submit(campaign, owner, ClaimCommand.COUNTER).receipt())
                    .isEqualTo(receipt);
            verify(producer).send(any(ClaimCommand.class));
        } finally {
            metrics.close();
        }
    }

    @Test
    void rejectsCallerTransactionBeforeReservationOrIntent(
            @Autowired TransactionTemplate transactions) {
        long campaign = 804009, owner = 999;
        var id = ClaimCommand.idFor(campaign, owner);
        when(producer.ready()).thenReturn(true);
        transactions.executeWithoutResult(
                status -> {
                    assertThat(TransactionSynchronizationManager.isSynchronizationActive())
                            .isTrue();
                    assertThatThrownBy(
                                    () ->
                                            springGateway.submit(
                                                    campaign, owner, ClaimCommand.COUNTER))
                            .isInstanceOf(IllegalStateException.class);
                    verifyNoInteractions(reservations, ticketService);
                    // 在调用方事务结束前检查，避免回滚掩盖未提交的发送意向。
                    assertThat(
                                    jdbc.queryForObject(
                                            "SELECT COUNT(*) FROM broker_claim_admissions WHERE claim_id=?",
                                            Integer.class,
                                            id.toString()))
                            .isZero();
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
        doAnswer(
                        call -> {
                            // 事务同步状态属于请求线程，必须在进入发送时采集。
                            synchronization.set(
                                    TransactionSynchronizationManager.isSynchronizationActive());
                            transaction.set(
                                    TransactionSynchronizationManager.isActualTransactionActive());
                            bound.set(TransactionSynchronizationManager.hasResource(source));
                            sending.countDown();
                            assertThat(ack.await(15, SECONDS)).isTrue();
                            return null;
                        })
                .when(producer)
                .send(any(ClaimCommand.class));
        int before = pool.getActiveConnections();
        int during;
        try (var executor = Executors.newSingleThreadExecutor()) {
            var result =
                    executor.submit(
                            () -> springGateway.submit(campaign, owner, ClaimCommand.COUNTER));
            try {
                assertThat(sending.await(10, SECONDS)).isTrue();
                during = pool.getActiveConnections();
            } finally {
                ack.countDown();
            }
            assertThat(result.get(10, SECONDS).receipt().claimId()).isEqualTo(id.toString());
        }
        int after = pool.getActiveConnections();
        var confirmed =
                jdbc.queryForObject(
                        """
                SELECT COUNT(*) FROM broker_claim_admissions
                WHERE claim_id=? AND confirmed_at IS NOT NULL AND sending_token IS NULL AND sending_until IS NULL
                """,
                        Integer.class,
                        id.toString());
        var directory = Files.createDirectories(Path.of("target/broker-send-contention"));
        Files.writeString(
                directory.resolve("pinned.json"),
                json.writerWithDefaultPrettyPrinter()
                        .writeValueAsString(
                                Map.of(
                                        "springProxy",
                                        AopUtils.isAopProxy(springGateway),
                                        "synchronizationDuringAck",
                                        synchronization.get(),
                                        "transactionDuringAck",
                                        transaction.get(),
                                        "connectionBoundDuringAck",
                                        bound.get(),
                                        "activePoolBefore",
                                        before,
                                        "activePoolDuringAck",
                                        during,
                                        "activePoolAfter",
                                        after,
                                        "confirmedRows",
                                        confirmed)));
        assertThat(confirmed).isOne();
        assertThat(transaction.get()).isFalse();
        // 池级读数可能包含后台任务，回归断言仅针对当前请求线程。
        assertThat(bound.get())
                .as("primary connection bound while waiting for broker ACK")
                .isFalse();
    }

    @Test
    @Timeout(40)
    void duplicateRequestsWhileSendingDoNotRepeatJournalWork() throws Exception {
        measureContention(false);
    }

    @Test
    @Timeout(40)
    void fastDurableConfirmationServesAllWaitingRequests() throws Exception {
        measureContention(true);
    }

    private void measureContention(boolean fast) throws Exception {
        long campaign = fast ? 804011 : 804005, owner = 997;
        var id = ClaimCommand.idFor(campaign, owner);
        int duplicates = 16;
        var borrows = new AtomicInteger();
        var begins = new AtomicInteger();
        var sends = new AtomicInteger();
        var committed = new AtomicBoolean();
        var premature = new AtomicInteger();
        // 只包裹受理清单的 JdbcTemplate，排除容器健康检查及测试断言自己的查询。
        var source =
                new DelegatingDataSource(jdbc.getDataSource()) {
                    @Override
                    public Connection getConnection() throws SQLException {
                        var connection = super.getConnection();
                        borrows.incrementAndGet();
                        return connection;
                    }
                };
        var metrics = new SimpleMeterRegistry();
        var admissions =
                new BrokerClaimAdmissions(new JdbcTemplate(source), config, metrics) {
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
        doAnswer(
                        call -> {
                            sends.incrementAndGet();
                            sending.countDown();
                            assertThat(ack.await(15, SECONDS)).isTrue();
                            return null;
                        })
                .when(sender)
                .send(any(ClaimCommand.class));
        var beans = new StaticListableBeanFactory();
        beans.addBean("sender", sender);
        var budget = mock(ClaimQueueBudget.class);
        // 对应 claim-queue.lua 中尚未确认、仍在租期内的同一预约。
        when(budget.reserveForSubmit(campaign, id)).thenReturn(Optional.of("reserved"));
        var tickets = mock(ClaimTickets.class);
        when(tickets.sign(id, owner)).thenReturn("test-only");
        var requests = new ArrayList<Future<String>>();
        var ready = new CountDownLatch(duplicates);
        var go = new CountDownLatch(1);
        var finished = new CountDownLatch(duplicates);
        int unknown = 0;
        int peak = 0;
        var gateway =
                new ClaimQueueGateway(
                        beans.getBeanProvider(RocketMqRuntime.class),
                        admissions,
                        budget,
                        tickets,
                        mock(ClaimPollDelay.class),
                        Clock.systemUTC(),
                        metrics,
                        false);
        try (var executor = Executors.newFixedThreadPool(duplicates + 1)) {
            var first =
                    executor.submit(() -> gateway.submit(campaign, owner, ClaimCommand.COUNTER));
            try {
                assertThat(sending.await(10, SECONDS)).isTrue();
                for (int i = 0; i < duplicates; i++) {
                    requests.add(
                            executor.submit(
                                    () -> {
                                        ready.countDown();
                                        assertThat(go.await(5, SECONDS)).isTrue();
                                        try {
                                            var result =
                                                    gateway.submit(
                                                            campaign, owner, ClaimCommand.COUNTER);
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
                // 建线程的时间不能挤占先就绪者的等待预算。
                assertThat(ready.await(5, SECONDS)).isTrue();
                go.countDown();
                // 快组在全部进入等待后才放行，慢组等所有跟随者超时，首发仍能正常提交。
                long deadline = System.nanoTime() + SECONDS.toNanos(2);
                do {
                    peak = Math.max(peak, gateway.activeWaiters());
                    if (peak == duplicates) break;
                } while (!finished.await(1, MILLISECONDS) && System.nanoTime() < deadline);
                assertThat(peak).isEqualTo(duplicates);
                if (!fast) assertThat(finished.await(2, SECONDS)).isTrue();
                assertThat(borrows.get()).as("only the intent before ACK").isOne();
            } finally {
                go.countDown();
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
        var confirmed =
                jdbc.queryForObject(
                        """
                SELECT COUNT(*) FROM broker_claim_admissions
                WHERE claim_id=? AND confirmed_at IS NOT NULL AND sending_token IS NULL AND sending_until IS NULL
                """,
                        Integer.class,
                        id.toString());
        var directory = Files.createDirectories(Path.of("target/broker-send-contention"));
        Files.writeString(
                directory.resolve(fast ? "quick.json" : "result.json"),
                json.writerWithDefaultPrettyPrinter()
                        .writeValueAsString(
                                Map.ofEntries(
                                        Map.entry("requests", duplicates + 1),
                                        Map.entry("beginCalls", begins.get()),
                                        Map.entry("journalBorrows", borrows.get()),
                                        Map.entry("sends", sends.get()),
                                        Map.entry("confirmedRows", confirmed),
                                        Map.entry("unknown", unknown),
                                        Map.entry("prematureReceipts", premature.get()),
                                        Map.entry("sameReceipts", duplicates + 1 - unknown),
                                        Map.entry("peak", peak),
                                        Map.entry("waitersLeft", gateway.activeWaiters()),
                                        Map.entry("inFlightLeft", gateway.inFlight()))));
        verify(budget).reserveForSubmit(campaign, id);
        verify(budget).confirmed(campaign, id, "reserved", false);
        verify(tickets).sign(id, owner);
        assertThat(gateway.activeWaiters()).isZero();
        assertThat(gateway.inFlight()).isZero();
        assertThat(unknown).isEqualTo(fast ? 0 : duplicates);
        assertThat(premature.get()).isZero();
        assertThat(confirmed).isOne();
        assertThat(sends.get()).isOne();
        assertThat(begins.get()).isOne();
        assertThat(borrows.get()).as("one intent and one durable confirmation").isEqualTo(2);
    }
}
