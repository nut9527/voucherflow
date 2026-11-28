package com.example.voucherflow.infrastructure;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.queue.ClaimCommand;
import com.example.voucherflow.queue.ClaimDecisions;
import com.example.voucherflow.queue.ClaimQueueBudget;
import com.example.voucherflow.queue.ClaimQueueProperties;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.StaticSessionCredentialsProvider;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.ObjectMapper;

/**
 * Maintains independent producer and consumer clients so ordinary claims never wait for the broker.
 */
public final class RocketMqRuntime implements AutoCloseable {
    public static final String TOPIC = "vf_claim_requests";
    public static final String GROUP = "vf_claim_workers";
    private static final Logger log = LoggerFactory.getLogger(RocketMqRuntime.class);
    private final ClientServiceProvider provider = ClientServiceProvider.loadService();
    private final ClaimQueueProperties config;
    private final ClientConfiguration client;
    private final ClaimDecisions decisions;
    private final ClaimQueueBudget budget;
    private final ObjectMapper json;
    private final ScheduledExecutorService connector =
            Executors.newSingleThreadScheduledExecutor(
                    Thread.ofPlatform().name("claim-mq-connect").factory());
    private final ExecutorService workers;
    private final int workerCount;
    private final long claimIntervalNanos;
    private volatile Producer producer;
    private volatile SimpleConsumer consumer;
    private volatile boolean stopping;

    RocketMqRuntime(
            ClaimQueueProperties config,
            ClaimDecisions decisions,
            ClaimQueueBudget budget,
            ObjectMapper json) {
        this.config = config;
        this.decisions = decisions;
        this.budget = budget;
        this.json = json;
        var builder =
                ClientConfiguration.newBuilder()
                        .setEndpoints(config.endpoints())
                        .setRequestTimeout(config.requestTimeout())
                        .enableSsl(config.tls());
        if (!config.accessKey().isBlank())
            builder.setCredentialProvider(
                    new StaticSessionCredentialsProvider(config.accessKey(), config.secretKey()));
        client = builder.build();
        workerCount = Math.min(config.consumerThreads(), config.workerRate());
        claimIntervalNanos = TimeUnit.SECONDS.toNanos(1) * workerCount / config.workerRate();
        workers =
                Executors.newFixedThreadPool(
                        workerCount, Thread.ofPlatform().name("claim-consume-", 0).factory());
    }

    public void start() {
        connector.scheduleWithFixedDelay(this::connect, 0, 3, TimeUnit.SECONDS);
    }

    private synchronized void connect() {
        if (stopping) return;
        try {
            if (producer == null)
                producer =
                        provider.newProducerBuilder()
                                .setClientConfiguration(client)
                                .setTopics(TOPIC)
                                .setMaxAttempts(1)
                                .build();
            if (config.consumerEnabled() && consumer == null) {
                consumer =
                        provider.newSimpleConsumerBuilder()
                                .setClientConfiguration(client)
                                .setConsumerGroup(GROUP)
                                .setAwaitDuration(Duration.ofSeconds(8))
                                .setSubscriptionExpressions(Map.of(TOPIC, FilterExpression.SUB_ALL))
                                .build();
                for (int i = 0; i < workerCount; i++) workers.submit(this::consume);
            }
        } catch (Exception ex) {
            log.warn("Claim broker connection unavailable: {}", ex.getMessage());
        }
    }

    public boolean ready() {
        return producer != null && !stopping;
    }

    public void send(ClaimCommand command) {
        Producer current = producer;
        if (current == null || stopping) throw new BusinessException(ErrorCode.SYSTEM_BUSY);
        var message =
                provider.newMessageBuilder()
                        .setTopic(TOPIC)
                        .setKeys(command.claimId().toString())
                        .setBody(json.writeValueAsBytes(command))
                        .build();
        try {
            current.send(message);
        } catch (ClientException | RuntimeException ex) {
            log.warn(
                    "Claim send outcome unknown, claimId={}, error={}",
                    command.claimId(),
                    ex.getClass().getSimpleName());
            throw new BusinessException(ErrorCode.RESULT_UNKNOWN);
        }
    }

    private void consume() {
        long nextClaim = System.nanoTime();
        while (!stopping) {
            try {
                for (var message : consumer.receive(8, Duration.ofSeconds(30))) {
                    TimeUnit.NANOSECONDS.sleep(nextClaim - System.nanoTime());
                    if (stopping) return;
                    // Pace database work even when the broker has a full backlog.
                    nextClaim = System.nanoTime() + claimIntervalNanos;
                    process(message);
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception ex) {
                if (stopping) return;
                log.warn("Claim receive failed: {}", ex.getMessage());
                try {
                    Thread.sleep(500);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private void process(MessageView message) {
        try {
            ByteBuffer buffer = message.getBody();
            byte[] bytes = new byte[buffer.remaining()];
            buffer.get(bytes);
            ClaimCommand command = json.readValue(bytes, ClaimCommand.class);
            decisions.process(command);
            budget.completed(command.claimId());
            consumer.ack(message);
        } catch (Exception ex) {
            log.warn(
                    "Claim delivery deferred, messageId={}, attempt={}, error={}",
                    message.getMessageId(),
                    message.getDeliveryAttempt(),
                    ex.toString());
        }
    }

    @Override
    public synchronized void close() throws Exception {
        if (stopping) return;
        stopping = true;
        connector.shutdownNow();
        workers.shutdown();
        try {
            if (!workers.awaitTermination(8, TimeUnit.SECONDS)) workers.shutdownNow();
        } finally {
            try {
                if (consumer != null) consumer.close();
            } finally {
                if (producer != null) producer.close();
            }
        }
    }
}
