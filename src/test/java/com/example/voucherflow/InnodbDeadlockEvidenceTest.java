package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class InnodbDeadlockEvidenceTest {
    private static final String HEADER =
            """
            ------------------------
            LATEST DETECTED DEADLOCK
            ------------------------
            2026-12-14 12:34:56 0x0000
            """;
    private static final String END = "*** WE ROLL BACK TRANSACTION (2)\n";

    private static String participant(int n, int held, int waiting) {
        return """
                *** (%1$d) TRANSACTION:
                TRANSACTION 300%1$d, ACTIVE 0 sec inserting
                MySQL thread id 8%1$d, OS thread handle 1234, query id 12 192.0.2.1 private_user update
                insert into claim_inbox values ('private_parameter')

                *** (%1$d) HOLDS THE LOCK(S):
                RECORD LOCKS space id 5 page no 42 n bits 80 index uk_claim_inbox_active_slot of table `voucherflow_test`.`claim_inbox` trx id 300%1$d lock mode S locks gap before rec
                Record lock, heap no %2$d PHYSICAL RECORD: n_fields 2
                 0: len 8; hex deadbeef; asc private_row;;

                *** (%1$d) WAITING FOR THIS LOCK TO BE GRANTED:
                RECORD LOCKS space id 5 page no 42 n bits 80 index uk_claim_inbox_active_slot of table `voucherflow_test`.`claim_inbox` trx id 300%1$d lock_mode X locks gap before rec insert intention waiting
                Record lock, heap no %3$d PHYSICAL RECORD: n_fields 2
                """
                .formatted(n, held, waiting);
    }

    @Test
    void retainsOnlyStructuredEvidenceForTheCompleteCycle() {
        String status =
                HEADER
                        + participant(1, 3, 7)
                        + participant(2, 7, 4)
                        + participant(3, 4, 3)
                        + END
                        + "TRANSACTIONS\n"
                        + participant(4, 9, 8);
        var report = InnodbDeadlockEvidence.parse(status.replace("\n", "\r\n"));
        assertThat(report.detectedAt()).isEqualTo("2026-12-14 12:34:56");
        assertThat(report.victim()).isEqualTo(2);
        assertThat(report.complete()).isTrue();
        assertThat(report.participants()).hasSize(3);
        var first = report.participants().getFirst();
        assertThat(first.connectionId()).isEqualTo(81);
        assertThat(first.transactionId()).isEqualTo("3001");
        assertThat(first.currentStatement()).isEqualTo("INSERT");
        assertThat(first.held().getFirst().mode()).isEqualTo("S,GAP");
        var waiting = first.waiting().getFirst();
        assertThat(waiting.mode()).isEqualTo("X,GAP,INSERT_INTENTION");
        assertThat(waiting.table()).isEqualTo("claim_inbox");
        assertThat(waiting.index()).isEqualTo("uk_claim_inbox_active_slot");
        assertThat(waiting.heaps()).containsExactly(7);
        assertThat(report.toString())
                .doesNotContain(
                        "private_", "192.0.2", "deadbeef", "insert into", "voucherflow_test");
    }

    @Test
    void requiresBothDirectionsAndExactRecordIdentity() {
        String pair = HEADER + participant(1, 3, 7) + participant(2, 7, 3) + END;
        assertThat(InnodbDeadlockEvidence.parse(pair).complete()).isTrue();
        for (var broken :
                new String[] {
                    pair.replaceFirst("page no 42", "page no 43"),
                    pair.replaceFirst("heap no 3", "heap no 4"),
                    pair.replaceFirst("trx id 3001", "trx id 3002"),
                    pair.replaceFirst("thread id 81", "thread id 82"),
                    pair.replaceFirst("uk_claim_inbox_active_slot", "PRIMARY"),
                    pair.replace(END, ""),
                    pair.replace(END, "*** WE ROLL BACK TRANSACTION (3)\n"),
                    HEADER + participant(1, 3, 7) + END
                }) {
            assertThat(InnodbDeadlockEvidence.parse(broken).complete()).isFalse();
        }
    }

    @Test
    void distinguishesMissingAndUnrelatedEvidenceWithoutReturningOtherIdentifiers() {
        assertThat(InnodbDeadlockEvidence.parse(null)).isNull();
        assertThat(InnodbDeadlockEvidence.parse("TRANSACTIONS\n" + participant(1, 2, 3))).isNull();
        var other =
                InnodbDeadlockEvidence.parse(
                        (HEADER + participant(1, 2, 3) + participant(2, 3, 2) + END)
                                .replace("voucherflow_test", "private_schema")
                                .replace("claim_inbox", "private_table"));
        assertThat(other.complete()).isFalse();
        assertThat(other.toString()).doesNotContain("private_");
        assertThat(other.participants().getFirst().waiting()).isEmpty();
    }
}
