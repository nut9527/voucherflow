package com.example.voucherflow.reconciliation;

import jakarta.annotation.PostConstruct;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/** 控制对账扫描每批最多读取的订单数量。 */
@Component
@ConfigurationProperties("voucherflow.reconciliation")
public class ReconciliationProperties {
    private int batchSize = 200;
    private int maxBatchesPerTick = 4;
    private int statementPageSize = 100;
    private long statementGraceMs = 300_000;

    public int getStatementPageSize() {
        return statementPageSize;
    }

    public void setStatementPageSize(int value) {
        statementPageSize = value;
    }

    public long getStatementGraceMs() {
        return statementGraceMs;
    }

    public void setStatementGraceMs(long value) {
        statementGraceMs = value;
    }

    public int getMaxBatchesPerTick() {
        return maxBatchesPerTick;
    }

    public void setMaxBatchesPerTick(int maxBatchesPerTick) {
        this.maxBatchesPerTick = maxBatchesPerTick;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public void setBatchSize(int batchSize) {
        this.batchSize = batchSize;
    }

    @PostConstruct
    void validate() {
        if (statementPageSize < 1
                || statementPageSize > 100
                || statementGraceMs < 0
                || statementGraceMs > 86_400_000) {
            throw new IllegalArgumentException(
                    "Invalid supplier statement page size or grace period");
        }
        if (maxBatchesPerTick < 1 || maxBatchesPerTick > 16) {
            throw new IllegalArgumentException(
                    "Reconciliation max batches per tick must be between 1 and 16");
        }
        if (batchSize < 1 || batchSize > 1000) {
            throw new IllegalArgumentException(
                    "Reconciliation batch size must be between 1 and 1000");
        }
    }
}
