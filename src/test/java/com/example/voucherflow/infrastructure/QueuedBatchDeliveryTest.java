package com.example.voucherflow.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.example.voucherflow.queue.ClaimCommand;
import com.example.voucherflow.queue.ClaimDecisions;
import com.example.voucherflow.queue.ClaimQueueBudget;
import com.example.voucherflow.queue.ClaimQueueProperties;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.transaction.TransactionSystemException;
import tools.jackson.databind.json.JsonMapper;

class QueuedBatchDeliveryTest {
    private final ClaimDecisions decisions = mock(ClaimDecisions.class);
    private final ClaimQueueBudget budget = mock(ClaimQueueBudget.class);
    private final SimpleConsumer receiver = mock(SimpleConsumer.class);
    private final JsonMapper json = JsonMapper.builder().build();
    private final RocketMqRuntime runtime =
            new RocketMqRuntime(
                    new ClaimQueueProperties(
                            false,
                            true,
                            "127.0.0.1:8081",
                            false,
                            "",
                            "",
                            "",
                            1,
                            1000,
                            80,
                            Duration.ofSeconds(40),
                            Duration.ofSeconds(3)),
                    decisions,
                    budget,
                    json,
                    4);
    private final ClaimCommand first = new ClaimCommand(1, 11, Instant.EPOCH);
    private final ClaimCommand second = new ClaimCommand(1, 12, Instant.EPOCH);
    private final List<ClaimCommand> batch = List.of(first, second);

    @AfterEach
    void close() throws Exception {
        runtime.close();
    }

    @Test
    void cleansAndAcknowledgesEachMessageOnlyAfterTheBatchCommits() throws Exception {
        var a = message(first, 1);
        var b = message(second, 1);
        when(decisions.tryProcessLocalBatch(batch)).thenReturn(true);
        runtime.processReceived(receiver, List.of(a, b));

        var sequence = inOrder(decisions, budget, receiver);
        sequence.verify(decisions).tryProcessLocalBatch(batch);
        sequence.verify(budget).completed(first.campaignId(), first.claimId());
        sequence.verify(receiver).ack(a);
        sequence.verify(budget).completed(second.campaignId(), second.claimId());
        sequence.verify(receiver).ack(b);
        verifyNoMoreInteractions(decisions, budget, receiver);
    }

    @Test
    void fallsBackToSingleDecisionsWhenTheBatchDeclines() throws Exception {
        var a = message(first, 1);
        var b = message(second, 1);
        when(decisions.tryProcessLocalBatch(batch)).thenReturn(false);
        runtime.processReceived(receiver, List.of(a, b));
        var sequence = inOrder(decisions, budget, receiver);
        sequence.verify(decisions).tryProcessLocalBatch(batch);
        sequence.verify(decisions).process(first);
        sequence.verify(budget).completed(first.campaignId(), first.claimId());
        sequence.verify(receiver).ack(a);
        sequence.verify(decisions).process(second);
        sequence.verify(budget).completed(second.campaignId(), second.claimId());
        sequence.verify(receiver).ack(b);
        verifyNoMoreInteractions(decisions, budget, receiver);
    }

    @Test
    void skipsJsonNullAndAcknowledgesOnlyTheTwoValidClaims() throws Exception {
        var a = message(first, 1);
        var empty = message(null, 1);
        var b = message(second, 1);
        when(decisions.tryProcessLocalBatch(batch)).thenReturn(true);
        runtime.processReceived(receiver, List.of(a, empty, b));

        var sequence = inOrder(decisions, budget, receiver);
        sequence.verify(decisions).tryProcessLocalBatch(batch);
        sequence.verify(budget).completed(first.campaignId(), first.claimId());
        sequence.verify(receiver).ack(a);
        sequence.verify(budget).completed(second.campaignId(), second.claimId());
        sequence.verify(receiver).ack(b);
        verify(receiver, never()).ack(empty);
        verifyNoMoreInteractions(decisions, budget, receiver);
    }

    @Test
    void unknownCommitLeavesEveryMessageForBrokerRedelivery() throws Exception {
        when(decisions.tryProcessLocalBatch(batch))
                .thenThrow(new TransactionSystemException("commit outcome unknown"));
        runtime.processReceived(receiver, List.of(message(first, 1), message(second, 1)));
        verify(decisions).tryProcessLocalBatch(batch);
        verifyNoMoreInteractions(decisions);
        verifyNoInteractions(budget, receiver);
    }

    @Test
    void failedCleanupDefersOnlyThatMessage() throws Exception {
        var a = message(first, 1);
        var b = message(second, 1);
        when(decisions.tryProcessLocalBatch(batch)).thenReturn(true);
        doThrow(new DataAccessResourceFailureException("Redis unavailable"))
                .when(budget)
                .completed(first.campaignId(), first.claimId());
        runtime.processReceived(receiver, List.of(a, b));
        verify(receiver, never()).ack(a);
        verify(budget).completed(second.campaignId(), second.claimId());
        verify(receiver).ack(b);
    }

    @Test
    void splitsAtCampaignBoundariesAndProcessesRedeliveriesIndividually() throws Exception {
        var later = new ClaimCommand(2, 13, Instant.EPOCH);
        var retried = new ClaimCommand(2, 14, Instant.EPOCH);
        when(decisions.tryProcessLocalBatch(batch)).thenReturn(true);
        runtime.processReceived(
                receiver,
                List.of(
                        message(first, 1),
                        message(second, 1),
                        message(later, 1),
                        message(retried, 2)));
        var sequence = inOrder(decisions);
        sequence.verify(decisions).tryProcessLocalBatch(batch);
        sequence.verify(decisions).process(later);
        sequence.verify(decisions).process(retried);
        verifyNoMoreInteractions(decisions);
    }

    @Test
    void originalMessageShapeIsHandledOnlyByCounterWorker() throws Exception {
        var legacy = mock(MessageView.class);
        when(legacy.getBody())
                .thenAnswer(
                        ignored ->
                                ByteBuffer.wrap(
                                        json.writeValueAsBytes(
                                                java.util.Map.of(
                                                        "campaignId",
                                                        1,
                                                        "userId",
                                                        11,
                                                        "submittedAt",
                                                        Instant.EPOCH))));
        var unit = new ClaimCommand(1, 11, Instant.EPOCH, ClaimCommand.UNIT_POOL);
        var newDelivery = message(unit, 1);
        runtime.process(receiver, legacy);
        runtime.process(receiver, newDelivery);
        verify(decisions).process(first);
        verify(decisions, never()).process(unit);
        verify(receiver).ack(legacy);
        verify(receiver, never()).ack(newDelivery);
        try (var unitWorker =
                new RocketMqRuntime(
                        new ClaimQueueProperties(
                                false,
                                true,
                                "127.0.0.1:8081",
                                false,
                                "",
                                "",
                                "",
                                1,
                                1000,
                                80,
                                Duration.ofSeconds(40),
                                Duration.ofSeconds(3)),
                        decisions,
                        budget,
                        json,
                        1,
                        false,
                        8,
                        false,
                        false,
                        RocketMqRuntime.WorkerEngine.UNIT_POOL)) {
            unitWorker.process(receiver, legacy);
            unitWorker.process(receiver, message(unit, 1));
        }
        verify(decisions).process(first);
        verify(decisions).process(unit);
    }

    @Test
    void groupsNonAdjacentSameBucketClaimsAndKeepsRedeliveriesSingle() throws Exception {
        var separate = new ClaimCommand(1, 13, Instant.EPOCH);
        var replay = new ClaimCommand(1, 14, Instant.EPOCH);
        when(decisions.routingBucket(first)).thenReturn(3);
        when(decisions.routingBucket(second)).thenReturn(3);
        when(decisions.routingBucket(separate)).thenReturn(4);
        when(receiver.ackAsync(any())).thenReturn(CompletableFuture.completedFuture(null));
        var firstDelivery = message(first, 1);
        var secondDelivery = message(second, 1);
        var separateDelivery = message(separate, 1);
        var replayDelivery = message(replay, 2);
        when(receiver.ackAsync(firstDelivery))
                .thenReturn(
                        CompletableFuture.failedFuture(
                                new IllegalStateException("Broker acknowledgement failed")));
        var runningGroups = new CountDownLatch(2);
        when(decisions.tryProcessLocalBatch(batch))
                .thenAnswer(
                        call -> {
                            runningGroups.countDown();
                            assertThat(runningGroups.await(3, TimeUnit.SECONDS)).isTrue();
                            return true;
                        });
        doAnswer(
                        call -> {
                            runningGroups.countDown();
                            assertThat(runningGroups.await(3, TimeUnit.SECONDS)).isTrue();
                            return null;
                        })
                .when(decisions)
                .process(separate);
        try (var grouped =
                new RocketMqRuntime(
                        new ClaimQueueProperties(
                                false,
                                true,
                                "127.0.0.1:8081",
                                false,
                                "",
                                "",
                                "",
                                2,
                                1000,
                                80,
                                Duration.ofSeconds(40),
                                Duration.ofSeconds(3)),
                        decisions,
                        budget,
                        json,
                        4,
                        true)) {
            grouped.processReceived(
                    receiver,
                    List.of(firstDelivery, separateDelivery, secondDelivery, replayDelivery));
        }
        verify(decisions).tryProcessLocalBatch(batch);
        verify(decisions).process(separate);
        verify(decisions).process(replay);
        verify(decisions, never()).routingBucket(replay);
        var completion = inOrder(budget, receiver);
        completion.verify(budget).completed(first.campaignId(), first.claimId());
        completion.verify(receiver).ackAsync(firstDelivery);
        verify(receiver).ackAsync(secondDelivery);
        verify(receiver).ackAsync(separateDelivery);
        verify(receiver).ackAsync(replayDelivery);
        verify(receiver, never()).ack(any());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void unitPoolGroupsAcrossPreferredBucketsAndAcknowledgesOnlyAfterBatchCleanup(
            boolean cleanupFails) throws Exception {
        var commands =
                java.util.stream.LongStream.rangeClosed(1, 16)
                        .mapToObj(
                                user ->
                                        new ClaimCommand(
                                                1, user, Instant.EPOCH, ClaimCommand.UNIT_POOL))
                        .toList();
        var messages = commands.stream().map(command -> message(command, 1)).toList();
        var ids = commands.stream().map(ClaimCommand::claimId).toList();
        when(decisions.tryProcessLocalBatch(commands)).thenReturn(true);
        if (cleanupFails) {
            doThrow(new DataAccessResourceFailureException("cleanup outcome unknown"))
                    .when(budget)
                    .completedBatch(1L, ids);
        } else {
            when(receiver.ackAsync(any())).thenReturn(CompletableFuture.completedFuture(null));
        }
        try (var worker =
                new RocketMqRuntime(
                        new ClaimQueueProperties(
                                false,
                                true,
                                "127.0.0.1:8081",
                                false,
                                "",
                                "",
                                "",
                                2,
                                1000,
                                80,
                                Duration.ofSeconds(40),
                                Duration.ofSeconds(3)),
                        decisions,
                        budget,
                        json,
                        16,
                        true,
                        24,
                        false,
                        false,
                        RocketMqRuntime.WorkerEngine.UNIT_POOL)) {
            worker.processReceived(receiver, messages);
        }
        var sequence = inOrder(decisions, budget, receiver);
        sequence.verify(decisions).tryProcessLocalBatch(commands);
        sequence.verify(budget).completedBatch(1L, ids);
        if (!cleanupFails) {
            for (var message : messages) sequence.verify(receiver).ackAsync(message);
        }
        verifyNoMoreInteractions(decisions, budget, receiver);
    }

    private MessageView message(ClaimCommand command, int attempt) {
        var message = mock(MessageView.class);
        when(message.getBody()).thenReturn(ByteBuffer.wrap(json.writeValueAsBytes(command)));
        when(message.getDeliveryAttempt()).thenReturn(attempt);
        return message;
    }
}
