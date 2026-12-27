package com.example.voucherflow.fulfillment.supplier;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

/** 供应商冻结账单的一页。行号标识证据，重复请求号也必须按原次序保留。 */
public record SupplierStatementPage(
        String batchId,
        @JsonProperty(required = true) long fromMs,
        @JsonProperty(required = true) long untilMs,
        @JsonProperty(required = true) long totalRows,
        String checksum,
        List<Row> rows) {

    public record Row(
            long lineNo,
            String requestNo,
            String productCode,
            String subjectRef,
            String status,
            Long resultVersion,
            String voucherRef) {
        public SupplierProtocol.Result result() {
            return new SupplierProtocol.Result(
                    requestNo, productCode, subjectRef, status, resultVersion, voucherRef);
        }

        public String extend(String previousChecksum) {
            return SupplierProtocol.fingerprint(
                    previousChecksum,
                    Long.toString(lineNo),
                    requestNo,
                    productCode,
                    subjectRef,
                    status,
                    Long.toString(resultVersion),
                    voucherRef);
        }

        private void validate(long expectedLine) {
            if (lineNo != expectedLine
                    || !isUuid(requestNo)
                    || productCode == null
                    || productCode.isBlank()
                    || productCode.length() > 128
                    || subjectRef == null
                    || subjectRef.isBlank()
                    || subjectRef.length() > 128
                    || status == null
                    || resultVersion == null) {
                throw new IllegalArgumentException("Invalid supplier statement row");
            }
            result().validate();
        }
    }

    public static String seed(String batchId, long fromMs, long untilMs) {
        return SupplierProtocol.fingerprint(batchId, Long.toString(fromMs), Long.toString(untilMs));
    }

    static void validateRequest(
            String batchId, long fromMs, long untilMs, long afterLine, int limit) {
        if (!isUuid(batchId)
                || fromMs < 0
                || untilMs <= fromMs
                || untilMs - fromMs > Duration.ofDays(31).toMillis()
                || afterLine < 0
                || limit < 1
                || limit > 100) {
            throw new IllegalArgumentException("Invalid supplier statement request");
        }
    }

    void validate(
            String expectedBatch,
            long expectedFrom,
            long expectedUntil,
            long afterLine,
            int limit) {
        if (!expectedBatch.equals(batchId)
                || expectedFrom != fromMs
                || expectedUntil != untilMs
                || totalRows < afterLine
                || checksum == null
                || !checksum.matches("[0-9a-f]{64}")
                || rows == null
                || rows.size() != Math.min(limit, totalRows - afterLine)) {
            throw new IllegalArgumentException("Supplier statement does not match request");
        }
        for (int i = 0; i < rows.size(); i++) {
            rows.get(i).validate(afterLine + i + 1);
        }
    }

    private static boolean isUuid(String id) {
        return id != null
                && id.length() == 36
                && UUID.fromString(id).toString().equalsIgnoreCase(id);
    }
}
