package com.example.voucherflow.infrastructure;

import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.MeterRegistry;
import java.sql.Connection;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.core.env.Environment;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/** A peer must report its own effective settings before the driver starts the warmup. */
@Component
@ConditionalOnProperty(name = "voucherflow.load.verify-flow", havingValue = "true")
record ClaimFlowReadiness(
        DataSource dataSource, Environment env, MeterRegistry metrics, StringRedisTemplate redis) {
    @Order(Ordered.LOWEST_PRECEDENCE)
    @EventListener(ApplicationReadyEvent.class)
    void verify() throws Exception {
        var pool = dataSource.unwrap(HikariDataSource.class);
        try (Connection c = pool.getConnection()) {
            if (!c.isValid(2))
                throw new IllegalStateException("Claim database connection unavailable");
        }
        if (env.getProperty("voucherflow.write-isolation.enabled", Boolean.class, false)) {
            RedemptionPool.forRedemption(
                    () -> {
                        try (Connection c = dataSource.getConnection()) {
                            if (!c.isValid(2))
                                throw new IllegalStateException(
                                        "Redemption connection unavailable");
                        } catch (java.sql.SQLException failure) {
                            throw new IllegalStateException(failure);
                        }
                        return null;
                    });
        }
        boolean subscriber =
                enabled("result-wait-enabled") && enabled("result-wait-subscribe-enabled");
        boolean wakeup = enabled("integrated-claim-flow") && enabled("inbox-worker-enabled");
        try (var connection = redis.getConnectionFactory().getConnection()) {
            if (!"PONG".equals(connection.ping()))
                throw new IllegalStateException("Redis unavailable");
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (pool.getHikariPoolMXBean().getTotalConnections() < pool.getMaximumPoolSize()
                || (subscriber
                        && (metrics.get("vf.claim.result.signal.subscriptions").counter().count()
                                        < 1
                                || metrics.get("vf.claim.result.signal.subscribed").gauge().value()
                                        != 1))
                || (wakeup
                        && metrics.get("vf.claim.inbox.wakeup.subscribed").gauge().value() != 1)) {
            if (System.nanoTime() >= deadline)
                throw new IllegalStateException("Pool or subscription not ready");
            Thread.sleep(25);
        }
        int wakeupMs =
                enabled("integrated-claim-flow")
                        ? (int) metrics.get("vf.claim.inbox.wakeup.coalesce.ms").gauge().value()
                        : -1;
        LoggerFactory.getLogger(ClaimFlowReadiness.class)
                .info(
                        "VF_FLOW_READY integrated={} pool={} admission={} worker={} details={} wait={} directMs={} burstWaitMs={} resultsSubscribed={} inboxSubscribed={} issueValues={} issueStages={} wakeupMs={}",
                        enabled("integrated-claim-flow"),
                        pool.getMaximumPoolSize(),
                        setting("inbox-admission-batch-size"),
                        setting("inbox-worker-batch-size"),
                        setting("result-voucher-batch-size"),
                        enabled("result-wait-enabled"),
                        env.getProperty("voucherflow.write-isolation.direct-wait-ms", "0"),
                        env.getProperty("voucherflow.write-isolation.direct-burst-wait-ms", "0"),
                        subscriber,
                        wakeup,
                        enabled("issue-values"),
                        env.getProperty("voucherflow.load.issue-stages", "false"),
                        wakeupMs);
    }

    private boolean enabled(String name) {
        return Boolean.parseBoolean(setting(name));
    }

    private String setting(String name) {
        return env.getProperty("voucherflow.messaging." + name, "unset");
    }
}
