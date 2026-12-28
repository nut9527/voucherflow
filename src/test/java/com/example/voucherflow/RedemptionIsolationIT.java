package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.infrastructure.RedemptionPool;
import com.example.voucherflow.support.MySqlIntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.test.context.TestPropertySource;

@TestPropertySource(
        properties = {
            "voucherflow.write-isolation.enabled=true",
            "voucherflow.write-isolation.redeem-connections=1",
            "spring.datasource.hikari.maximum-pool-size=3"
        })
class RedemptionIsolationIT extends MySqlIntegrationTest {
    @Test
    void cashierCanBorrowAfterBothGeneralConnectionsHaveBeenTaken() throws Exception {
        var pool = jdbc.getDataSource().unwrap(RedemptionPool.class);
        assertThat(pool.getMaximumPoolSize()).isEqualTo(2);
        try (var first = pool.getConnection();
                var second = pool.getConnection()) {
            assertThat(pool.getHikariPoolMXBean().getActiveConnections()).isEqualTo(2);
            assertThat(
                            RedemptionPool.forRedemption(
                                    () -> jdbc.queryForObject("SELECT 1", Integer.class)))
                    .isEqualTo(1);
            assertThat(pool.getHikariPoolMXBean().getActiveConnections()).isEqualTo(2);
        }
    }
}
