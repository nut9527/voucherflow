package com.example.voucherflow.infrastructure;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.queue.ClaimCommand;
import com.example.voucherflow.queue.ClaimDecisions;
import com.example.voucherflow.queue.ClaimQueueBudget;
import com.example.voucherflow.queue.ClaimQueueProperties;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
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

/** 分别管理 RocketMQ 生产者和消费者，普通活动的直领请求可独立办理。 */
public final class RocketMqRuntime implements AutoCloseable {
    public static final String TOPIC = "vf_claim_requests";
    public static final String GROUP = "vf_claim_workers";
    public static final String UNIT_POOL_TOPIC = "vf_claim_unit_requests";
    public static final String UNIT_POOL_GROUP = "vf_claim_unit_workers";

    enum WorkerEngine {
        COUNTER,
        UNIT_POOL
    }

    private static final Logger log = LoggerFactory.getLogger(RocketMqRuntime.class);
    private static final Logger deliveryLog = LoggerFactory.getLogger("vf.load.claimDelivery");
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
    private final ExecutorService bucketWorkers;
    private final int workerCount;
    private final int batchSize;
    private final int receiveBatchSize;
    private final boolean producerEnabled;
    private final boolean unitPoolProducerEnabled;
    private final WorkerEngine workerEngine;
    private final long claimIntervalNanos;
    private final ReentrantLock pacing = new ReentrantLock(true);
    private long nextClaimNanos = System.nanoTime();
    private volatile Producer producer;
    private volatile SimpleConsumer consumer;
    private volatile boolean stopping;

    RocketMqRuntime(
            ClaimQueueProperties config,
            ClaimDecisions decisions,
            ClaimQueueBudget budget,
            ObjectMapper json,
            int batchSize) {
        this(config, decisions, budget, json, batchSize, false);
    }

    RocketMqRuntime(
            ClaimQueueProperties config,
            ClaimDecisions decisions,
            ClaimQueueBudget budget,
            ObjectMapper json,
            int batchSize,
            boolean bucketGroups) {
        this(config, decisions, budget, json, batchSize, bucketGroups, 8);
    }

    RocketMqRuntime(
            ClaimQueueProperties config,
            ClaimDecisions decisions,
            ClaimQueueBudget budget,
            ObjectMapper json,
            int batchSize,
            boolean bucketGroups,
            int receiveBatchSize) {
        this(
                config,
                decisions,
                budget,
                json,
                batchSize,
                bucketGroups,
                receiveBatchSize,
                true,
                false,
                WorkerEngine.COUNTER);
    }

    RocketMqRuntime(
            ClaimQueueProperties config,
            ClaimDecisions decisions,
            ClaimQueueBudget budget,
            ObjectMapper json,
            int batchSize,
            boolean bucketGroups,
            int receiveBatchSize,
            boolean producerEnabled,
            boolean unitPoolProducerEnabled,
            WorkerEngine workerEngine) {
        boolean unitPool = workerEngine == WorkerEngine.UNIT_POOL;
        int maxBatch =
                unitPool || !config.consumerEnabled() ? ClaimDecisions.MAX_UNIT_POOL_BATCH : 4;
        if (batchSize < 1 || batchSize > maxBatch)
            throw new IllegalArgumentException(
                    "worker-batch-size must be between 1 and " + maxBatch);
        if (receiveBatchSize < 1 || receiveBatchSize > 32)
            throw new IllegalArgumentException(
                    "worker-receive-batch-size must be between 1 and 32");
        this.batchSize =
                Math.min(
                        bucketGroups && workerEngine == WorkerEngine.COUNTER ? 2 : batchSize,
                        config.workerRate());
        this.receiveBatchSize = receiveBatchSize;
        this.producerEnabled = producerEnabled;
        this.unitPoolProducerEnabled = unitPoolProducerEnabled;
        this.workerEngine = workerEngine;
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
        claimIntervalNanos = Math.ceilDiv(TimeUnit.SECONDS.toNanos(1), (long) config.workerRate());
        workers =
                Executors.newFixedThreadPool(
                        workerCount, Thread.ofPlatform().name("claim-consume-", 0).factory());
        bucketWorkers =
                bucketGroups && !unitPool
                        ? Executors.newFixedThreadPool(
                                workerCount, Thread.ofPlatform().name("claim-bucket-", 0).factory())
                        : null;
    }

    public void start() {
        connector.scheduleWithFixedDelay(this::connect, 0, 3, TimeUnit.SECONDS);
    }

    private synchronized void connect() {
        if (stopping) return;
        try {
            if (producerEnabled && producer == null)
                producer =
                        provider.newProducerBuilder()
                                .setClientConfiguration(client)
                                .setTopics(
                                        unitPoolProducerEnabled
                                                ? new String[] {TOPIC, UNIT_POOL_TOPIC}
                                                : new String[] {TOPIC})
                                .setMaxAttempts(1)
                                .build();
            if (config.consumerEnabled() && consumer == null) {
                boolean unitPool = workerEngine == WorkerEngine.UNIT_POOL;
                consumer =
                        provider.newSimpleConsumerBuilder()
                                .setClientConfiguration(client)
                                .setConsumerGroup(unitPool ? UNIT_POOL_GROUP : GROUP)
                                .setAwaitDuration(Duration.ofSeconds(8))
                                .setSubscriptionExpressions(
                                        Map.of(
                                                unitPool ? UNIT_POOL_TOPIC : TOPIC,
                                                FilterExpression.SUB_ALL))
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

    public boolean unitPoolProducerEnabled() {
        return producerEnabled && unitPoolProducerEnabled;
    }

    public void send(ClaimCommand command) {
        Producer current = producer;
        boolean unitPool = command.engineVersion() == ClaimCommand.UNIT_POOL;
        if (current == null || stopping || (unitPool && !unitPoolProducerEnabled))
            throw new BusinessException(ErrorCode.SYSTEM_BUSY);
        // 旧主题保持原消息结构，允许原 Worker 在滚动升级期间继续消费。
        var body =
                unitPool
                        ? command
                        : Map.of(
                                "campaignId",
                                command.campaignId(),
                                "userId",
                                command.userId(),
                                "submittedAt",
                                command.submittedAt());
        var message =
                provider.newMessageBuilder()
                        .setTopic(unitPool ? UNIT_POOL_TOPIC : TOPIC)
                        .setKeys(command.claimId().toString())
                        .setBody(json.writeValueAsBytes(body))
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
        while (!stopping) {
            try {
                processReceived(
                        consumer, consumer.receive(receiveBatchSize, Duration.ofSeconds(30)));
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

    private void awaitClaimSlots(int count) throws InterruptedException {
        pacing.lockInterruptibly();
        try {
            // 整批在最后一条取得额度后才进入数据库，等待期间不占数据库连接。
            long lastSlot = nextClaimNanos + (count - 1L) * claimIntervalNanos;
            long remaining = lastSlot - System.nanoTime();
            if (remaining > 0) TimeUnit.NANOSECONDS.sleep(remaining);
            long now = System.nanoTime();
            // 调度迟醒时最多补一个时隙。落后两个时隙及以上时，从当前时刻重新计时。
            if (now - lastSlot >= 2 * claimIntervalNanos) lastSlot = now;
            nextClaimNanos = lastSlot + claimIntervalNanos;
        } finally {
            pacing.unlock();
        }
    }

    private record Delivery(MessageView message, ClaimCommand command, long receivedNanos) {}

    void processReceived(SimpleConsumer receiver, List<MessageView> messages)
            throws InterruptedException {
        if (workerEngine == WorkerEngine.UNIT_POOL && batchSize > 1) {
            processUnitGroups(receiver, messages);
            return;
        }
        if (batchSize == 1) {
            for (var message : messages) {
                awaitClaimSlots(1);
                if (stopping) return;
                process(receiver, message);
            }
            return;
        }
        if (bucketWorkers != null) {
            processByBucket(receiver, messages);
            return;
        }
        var batch = new ArrayList<Delivery>(batchSize);
        Consumer<Delivery> acknowledge = delivery -> acknowledge(receiver, delivery);
        for (var message : messages) {
            if (stopping) return;
            var delivery = decode(message);
            if (delivery == null) {
                awaitClaimSlots(1);
                continue;
            }
            // 只合并本次拉取中相邻的同活动新消息。重投逐笔隔离，避免连累同批其他用户。
            boolean redelivered = message.getDeliveryAttempt() > 1;
            if (!batch.isEmpty()
                    && (redelivered
                            || batch.getFirst().command().campaignId()
                                    != delivery.command().campaignId())) {
                flush(receiver, batch, acknowledge);
                batch.clear();
            }
            batch.add(delivery);
            if (redelivered || batch.size() == batchSize) {
                flush(receiver, batch, acknowledge);
                batch.clear();
            }
        }
        if (!batch.isEmpty()) flush(receiver, batch, acknowledge);
    }

    private record Bucket(long campaign, int number) {}

    private void processUnitGroups(SimpleConsumer receiver, List<MessageView> messages)
            throws InterruptedException {
        // 单元池可在不同库存桶分配。同活动的首次投递合并写入，每个拉取线程最多持有一批。
        var byCampaign = new LinkedHashMap<Long, List<Delivery>>();
        var retries = new ArrayList<Delivery>();
        for (var message : messages) {
            var delivery = decode(message);
            if (delivery == null) {
                awaitClaimSlots(1);
            } else if (message.getDeliveryAttempt() > 1) {
                retries.add(delivery);
            } else {
                byCampaign
                        .computeIfAbsent(delivery.command().campaignId(), key -> new ArrayList<>())
                        .add(delivery);
            }
        }
        var acks = new ArrayList<CompletableFuture<Void>>(messages.size());
        Consumer<Delivery> completeSingle =
                delivery -> acks.add(acknowledgeAsync(receiver, delivery));
        for (var campaign : byCampaign.values()) {
            for (int i = 0; i < campaign.size(); i += batchSize) {
                var batch = campaign.subList(i, Math.min(i + batchSize, campaign.size()));
                processUnitBatch(receiver, batch, acks, completeSingle);
            }
        }
        for (var delivery : retries)
            processUnitBatch(receiver, List.of(delivery), acks, completeSingle);
        try {
            CompletableFuture.allOf(acks.toArray(CompletableFuture<?>[]::new)).get();
        } catch (ExecutionException ex) {
            throw new IllegalStateException("Unit pool acknowledgement failed", ex.getCause());
        }
    }

    private void processUnitBatch(
            SimpleConsumer receiver,
            List<Delivery> batch,
            List<CompletableFuture<Void>> acks,
            Consumer<Delivery> completeSingle)
            throws InterruptedException {
        boolean timed = deliveryLog.isDebugEnabled();
        long pacingStart = timed ? System.nanoTime() : 0;
        awaitClaimSlots(batch.size());
        if (stopping) return;
        if (timed) {
            long ready = System.currentTimeMillis();
            long waitedUs = TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - pacingStart);
            for (var d : batch)
                deliveryLog.debug(
                        "VF_CLAIM_WORKER_READY {} {} {} {} {}",
                        d.command().campaignId(),
                        d.command().userId(),
                        ready,
                        TimeUnit.NANOSECONDS.toMicros(pacingStart - d.receivedNanos()),
                        waitedUs);
        }
        if (batch.size() > 1) {
            var commands = batch.stream().map(Delivery::command).toList();
            try {
                if (decisions.tryProcessLocalBatch(commands)) {
                    budget.completedBatch(
                            commands.getFirst().campaignId(),
                            commands.stream().map(ClaimCommand::claimId).toList());
                    for (var delivery : batch) acks.add(acknowledgeOnlyAsync(receiver, delivery));
                    return;
                }
            } catch (RuntimeException ex) {
                // 提交或清理结果未知时不确认，由重投查询持久化决定。
                for (var delivery : batch) deferred(delivery.message(), ex);
                return;
            }
        }
        for (var delivery : batch) processSingle(receiver, delivery, completeSingle);
    }

    private void processByBucket(SimpleConsumer receiver, List<MessageView> messages)
            throws InterruptedException {
        var groups = new LinkedHashMap<Bucket, List<Delivery>>();
        var tasks = new ArrayList<Callable<Void>>();
        var acknowledgements = new ConcurrentLinkedQueue<CompletableFuture<Void>>();
        Consumer<Delivery> acknowledge =
                delivery -> acknowledgements.add(acknowledgeAsync(receiver, delivery));
        for (var message : messages) {
            var delivery = decode(message);
            if (delivery == null) {
                awaitClaimSlots(1);
                continue;
            }
            var command = delivery.command();
            int bucket = message.getDeliveryAttempt() > 1 ? -1 : decisions.routingBucket(command);
            if (bucket < 0) {
                tasks.add(
                        () -> {
                            flush(receiver, List.of(delivery), acknowledge);
                            return null;
                        });
            } else {
                groups.computeIfAbsent(
                                new Bucket(command.campaignId(), bucket), key -> new ArrayList<>())
                        .add(delivery);
            }
        }
        for (var group : groups.values()) {
            tasks.add(
                    () -> {
                        for (int i = 0; i < group.size(); i += batchSize)
                            flush(
                                    receiver,
                                    group.subList(i, Math.min(group.size(), i + batchSize)),
                                    acknowledge);
                        return null;
                    });
        }
        // 每个消费线程等待本轮完结才再次拉取，限制待处理组数与在途事务数。
        for (var future : bucketWorkers.invokeAll(tasks)) {
            try {
                future.get();
            } catch (ExecutionException ex) {
                throw new IllegalStateException("Bucket delivery failed", ex.getCause());
            }
        }
        // 库存桶线程可以继续办理后续事务，每个拉取线程仍等待本轮确认，限制未确认消息数。
        try {
            CompletableFuture.allOf(acknowledgements.toArray(CompletableFuture<?>[]::new)).get();
        } catch (ExecutionException ex) {
            throw new IllegalStateException("Bucket acknowledgement failed", ex.getCause());
        }
    }

    private void flush(
            SimpleConsumer receiver, List<Delivery> batch, Consumer<Delivery> acknowledge)
            throws InterruptedException {
        awaitClaimSlots(batch.size());
        if (stopping) return;
        if (batch.size() > 1) {
            try {
                if (decisions.tryProcessLocalBatch(
                        batch.stream().map(Delivery::command).toList())) {
                    batch.forEach(acknowledge);
                    return;
                }
            } catch (RuntimeException ex) {
                // 提交结果可能未知。所有消息留给 Broker 重投，再逐笔查持久化决定。
                for (var delivery : batch) deferred(delivery.message(), ex);
                return;
            }
        }
        for (var delivery : batch) processSingle(receiver, delivery, acknowledge);
    }

    private Delivery decode(MessageView message) {
        try {
            ByteBuffer buffer = message.getBody();
            byte[] bytes = new byte[buffer.remaining()];
            buffer.get(bytes);
            ClaimCommand command = json.readValue(bytes, ClaimCommand.class);
            if (command == null) throw new IllegalArgumentException("Expected a claim command");
            if ((command.engineVersion() == ClaimCommand.UNIT_POOL)
                    != (workerEngine == WorkerEngine.UNIT_POOL))
                throw new IllegalArgumentException(
                        "Claim command belongs to a different worker engine");
            long received = 0;
            if (deliveryLog.isDebugEnabled()) {
                received = System.nanoTime();
                deliveryLog.debug(
                        "VF_CLAIM_RECEIVED {} {} {} {}",
                        command.campaignId(),
                        command.userId(),
                        System.currentTimeMillis(),
                        message.getDeliveryAttempt());
            }
            return new Delivery(message, command, received);
        } catch (Exception ex) {
            deferred(message, ex);
            return null;
        }
    }

    void process(SimpleConsumer receiver, MessageView message) {
        var delivery = decode(message);
        if (delivery != null)
            processSingle(receiver, delivery, completed -> acknowledge(receiver, completed));
    }

    private void processSingle(
            SimpleConsumer receiver, Delivery delivery, Consumer<Delivery> acknowledge) {
        try {
            decisions.process(delivery.command());
        } catch (ClaimDecisions.PoolTemporarilyEmpty unavailable) {
            try {
                receiver.changeInvisibleDuration(delivery.message(), Duration.ofSeconds(1));
            } catch (ClientException | RuntimeException ex) {
                deferred(delivery.message(), ex);
            }
            return;
        } catch (RuntimeException ex) {
            deferred(delivery.message(), ex);
            return;
        }
        acknowledge.accept(delivery);
    }

    private CompletableFuture<Void> acknowledgeAsync(SimpleConsumer receiver, Delivery delivery) {
        try {
            var command = delivery.command();
            budget.completed(command.campaignId(), command.claimId());
            return acknowledgeOnlyAsync(receiver, delivery);
        } catch (RuntimeException ex) {
            deferred(delivery.message(), ex);
            return CompletableFuture.completedFuture(null);
        }
    }

    private CompletableFuture<Void> acknowledgeOnlyAsync(
            SimpleConsumer receiver, Delivery delivery) {
        try {
            return receiver.ackAsync(delivery.message())
                    .exceptionally(
                            ex -> {
                                deferred(delivery.message(), ex);
                                return null;
                            });
        } catch (Exception ex) {
            deferred(delivery.message(), ex);
            return CompletableFuture.completedFuture(null);
        }
    }

    private void acknowledge(SimpleConsumer receiver, Delivery delivery) {
        try {
            var command = delivery.command();
            budget.completed(command.campaignId(), command.claimId());
            receiver.ack(delivery.message());
        } catch (Exception ex) {
            deferred(delivery.message(), ex);
        }
    }

    private static void deferred(MessageView message, Throwable ex) {
        log.warn(
                "Claim delivery deferred, messageId={}, attempt={}, error={}",
                message.getMessageId(),
                message.getDeliveryAttempt(),
                ex.toString());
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
            if (bucketWorkers != null) {
                bucketWorkers.shutdownNow();
                bucketWorkers.awaitTermination(8, TimeUnit.SECONDS);
            }
            try {
                if (consumer != null) consumer.close();
            } finally {
                if (producer != null) producer.close();
            }
        }
    }
}
