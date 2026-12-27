package com.example.voucherflow.fulfillment.supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.voucherflow.fulfillment.supplier.SupplierStatementPage.Row;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class SupplierStatementPageTest {
    private final String batch = UUID.randomUUID().toString();
    private final String request = UUID.randomUUID().toString();
    private final String seed = SupplierStatementPage.seed(batch, 100, 200);
    private final Row row = new Row(2, request, "product", "subject", "SUCCEEDED", 2L, "voucher");

    @Test
    void checksBatchPeriodAndCursorBeforeAcceptingAnyPage() {
        var page = new SupplierStatementPage(batch, 100, 200, 2, row.extend(seed), List.of(row));
        page.validate(batch, 100, 200, 1, 100);
        assertThatThrownBy(() -> page.validate(request, 100, 200, 1, 100))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> page.validate(batch, 99, 200, 1, 100))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> page.validate(batch, 100, 201, 1, 100))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> page.validate(batch, 100, 200, 0, 100))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> page.validate(batch, 100, 200, 0, 1))
                .isInstanceOf(IllegalArgumentException.class);
        var empty = new SupplierStatementPage(batch, 100, 200, 0, seed, List.of());
        empty.validate(batch, 100, 200, 0, 100);
        assertThatThrownBy(() -> empty.validate(batch, 100, 200, 1, 100))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsMalformedRowsWithoutDroppingOrRenumberingEvidence() {
        for (var invalid :
                List.of(
                        new Row(2, request, "p", "s", "NOT_FOUND", null, null),
                        new Row(2, request, "p", "s", "SUCCEEDED", 2L, null),
                        new Row(2, request, "p", "s", "REJECTED", 1L, "voucher"),
                        new Row(2, request, "p", "s", "ACCEPTED", 0L, null),
                        new Row(2, "bad-id", "p", "s", "REJECTED", 1L, null),
                        new Row(2, request, "p", " ", "REJECTED", 1L, null))) {
            var page = new SupplierStatementPage(batch, 100, 200, 2, seed, List.of(invalid));
            assertThatThrownBy(() -> page.validate(batch, 100, 200, 1, 100))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void rollingChecksumIncludesPositionAndOriginalFields() {
        assertThat(seed).isEqualTo(SupplierProtocol.fingerprint(batch, "100", "200"));
        assertThat(row.extend(seed))
                .isEqualTo(
                        SupplierProtocol.fingerprint(
                                seed,
                                "2",
                                request,
                                "product",
                                "subject",
                                "SUCCEEDED",
                                "2",
                                "voucher"));
        assertThat(row.extend(row.extend(seed))).isNotEqualTo(row.extend(seed));
    }
}
