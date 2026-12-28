package com.example.voucherflow.infrastructure;

import com.example.voucherflow.queue.ClaimDecisions;
import com.example.voucherflow.queue.ClaimFeedbackProperties;
import com.example.voucherflow.queue.ClaimQueueBudget;
import com.example.voucherflow.queue.ClaimQueueProperties;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.ObjectMapper;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties({ClaimQueueProperties.class, ClaimFeedbackProperties.class})
public class RocketMqConfiguration {
    @Bean(initMethod = "start", destroyMethod = "close")
    @ConditionalOnProperty(name = "voucherflow.messaging.enabled", havingValue = "true")
    RocketMqRuntime rocketMqRuntime(
            ClaimQueueProperties config,
            ClaimDecisions decisions,
            ClaimQueueBudget budget,
            ObjectMapper json,
            @Value("${voucherflow.messaging.worker-batch-size:1}") int batchSize,
            @Value("${voucherflow.messaging.worker-bucket-groups:false}") boolean bucketGroups,
            @Value("${voucherflow.messaging.worker-receive-batch-size:8}") int receiveBatchSize,
            @Value("${voucherflow.messaging.producer-enabled:true}") boolean producerEnabled,
            @Value("${voucherflow.messaging.unit-pool-producer-enabled:false}")
                    boolean unitPoolProducerEnabled,
            @Value("${voucherflow.messaging.worker-engine:COUNTER}")
                    RocketMqRuntime.WorkerEngine workerEngine) {
        return new RocketMqRuntime(
                config,
                decisions,
                budget,
                json,
                batchSize,
                bucketGroups,
                receiveBatchSize,
                producerEnabled,
                unitPoolProducerEnabled,
                workerEngine);
    }
}
