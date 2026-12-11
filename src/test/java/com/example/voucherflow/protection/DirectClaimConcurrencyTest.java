package com.example.voucherflow.protection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class DirectClaimConcurrencyTest {
    @Test
    void rejectsBeforeEnteringAFullTransactionAndReleasesOnFailure() {
        var capacity = new DirectClaimConcurrency(true, 1);
        assertThatThrownBy(() -> capacity.execute(() -> capacity.execute(() -> 1)))
                .isInstanceOf(AdmissionException.class);
        assertThat(capacity.execute(() -> 2)).isEqualTo(2);
    }
}
