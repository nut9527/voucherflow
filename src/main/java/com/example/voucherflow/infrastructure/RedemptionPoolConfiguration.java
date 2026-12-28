package com.example.voucherflow.infrastructure;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties;
import org.springframework.boot.jdbc.autoconfigure.JdbcConnectionDetails;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "voucherflow.write-isolation.enabled", havingValue = "true")
public class RedemptionPoolConfiguration {
    @Bean
    @ConfigurationProperties("spring.datasource.hikari")
    RedemptionPool dataSource(
            DataSourceProperties properties,
            ObjectProvider<JdbcConnectionDetails> details,
            @Value("${voucherflow.write-isolation.redeem-connections:2}") int reserved,
            ObjectProvider<Factory> factories) {
        if (reserved < 1)
            throw new IllegalArgumentException("At least one redemption connection is required");
        var pool = factories.getIfAvailable(() -> RedemptionPool::new).create(reserved);
        var connection = details.getIfAvailable();
        pool.setJdbcUrl(connection == null ? properties.determineUrl() : connection.getJdbcUrl());
        pool.setUsername(
                connection == null ? properties.determineUsername() : connection.getUsername());
        pool.setPassword(
                connection == null ? properties.determinePassword() : connection.getPassword());
        return pool;
    }

    public interface Factory {
        RedemptionPool create(int reserved);
    }
}
