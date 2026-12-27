package com.example.voucherflow.reconciliation;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;
import jakarta.validation.constraints.Size;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** 对账任务、差异及修复命令的接口请求与响应结构。 */
public final class ReconciliationDtos {
    private ReconciliationDtos() {}

    public record Batch(
            String batchId,
            String supplierId,
            String contractVersion,
            long fromMs,
            long untilMs,
            String state,
            long localCount,
            Long totalRows,
            long lastLine,
            String checksum,
            String rollingHash,
            Instant checkAfter,
            long checkCursor,
            long checked,
            long differenceCount) {}

    public record Finding(
            String id,
            String requestNo,
            String orderId,
            String diffType,
            String state,
            String repairDiffId,
            String evidence) {}

    public record RunRequest(@Positive long campaignId) {}

    public record RunDetail(
            String id,
            String campaignId,
            String state,
            String lastSeenId,
            String upperOrderId,
            long scannedCount,
            Instant cutoffAt,
            Instant startedAt,
            Instant finishedAt) {}

    public record DiffDetail(
            String id,
            String runId,
            String orderId,
            String diffType,
            long observedRevision,
            long supplierVersion,
            String targetEventId,
            String state,
            String evidence,
            Instant createdAt,
            Instant resolvedAt) {}

    public record RepairRequest(
            @NotNull UUID commandId,
            @PositiveOrZero long expectedRevision,
            @NotNull RepairOperation operation,
            @NotBlank @Size(max = 500) String reason) {}

    public record RepairPreview(
            String diffId,
            String orderId,
            long currentRevision,
            String supplierStatus,
            Long supplierVersion,
            String targetEventId,
            List<RepairOperation> allowedOperations,
            Instant observedAt) {}

    public record RepairReceipt(
            String commandId,
            String diffId,
            String orderId,
            String operation,
            long revision,
            String diffState) {}
}
