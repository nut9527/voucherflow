package com.example.voucherflow.infrastructure;

import com.example.voucherflow.queue.ClaimDecisions;
import com.example.voucherflow.queue.ClaimQueueBudget;
import com.example.voucherflow.queue.ClaimQueueProperties;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.ObjectMapper;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(ClaimQueueProperties.class)
public class RocketMqConfiguration {
    @Bean(initMethod = "start", destroyMethod = "close")
    @ConditionalOnProperty(name = "voucherflow.messaging.enabled", havingValue = "true")
    RocketMqRuntime rocketMqRuntime(
            ClaimQueueProperties config,
            ClaimDecisions decisions,
            ClaimQueueBudget budget,
            ObjectMapper json) {
        return new RocketMqRuntime(config, decisions, budget, json);
    }
}
