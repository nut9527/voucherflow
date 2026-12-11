package com.example.voucherflow.infrastructure;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.function.Supplier;

import org.springframework.beans.factory.InitializingBean;

import com.zaxxer.hikari.HikariDataSource;

/**
 * Reserves part of this instance's configured connection budget for redemption
 * transactions.
 */
public class RedemptionPool extends HikariDataSource implements InitializingBean {
    private static final ThreadLocal<Boolean> REDEEMING = new ThreadLocal<>();
    private final int reserved;
    private HikariDataSource cashiers;

    public RedemptionPool(int reserved) {
        this.reserved = reserved;
    }

    @Override
    public void afterPropertiesSet() {
        if (reserved == 0)
            return;
        int total = getMaximumPoolSize();
        if (reserved < 0 || reserved >= total) {
            throw new IllegalArgumentException("Redeem connections must be below the API pool budget");
        }
        var pool = new HikariDataSource();
        copyStateTo(pool);
        pool.setPoolName("voucherflow-redemption");
        pool.setMaximumPoolSize(reserved);
        pool.setMinimumIdle(reserved);
        setMaximumPoolSize(total - reserved);
        if (getMinimumIdle() > total - reserved)
            setMinimumIdle(total - reserved);
        cashiers = pool;
    }

    public static <T> T forRedemption(Supplier<T> action) {
        if (Boolean.TRUE.equals(REDEEMING.get()))
            return action.get();
        REDEEMING.set(true);
        try {
            return action.get();
        } finally {
            REDEEMING.remove();
        }
    }

    @Override
    public Connection getConnection() throws SQLException {
        if (cashiers != null && Boolean.TRUE.equals(REDEEMING.get()))
            return cashiers.getConnection();
        return super.getConnection();
    }

    @Override
    public void close() {
        try {
            if (cashiers != null)
                cashiers.close();
        } finally {
            super.close();
        }
    }
}
