package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CapacityGatewayTest {
    @Test
    void writesEveryPlannedPostIncludingMissesButExcludesStoreTraffic(@TempDir Path dir)
            throws Exception {
        var sent = new SqlCapacityExercise.Attempt("hotA", null, 12_000_000_000L, 0);
        var missed = new SqlCapacityExercise.Attempt("hotB", null, sent.offset, 0);
        var store = new SqlCapacityExercise.Attempt("direct", null, sent.offset, 0);
        sent.rate = missed.rate = 1240;
        sent.checked = missed.checked = sent.offset + 2000;
        sent.outcome = "202_OK";
        sent.sent = sent.checked;
        sent.received = sent.released = sent.sent + 2000000;
        sent.hop = new CapacityTimeline.Hop(1, 3, 10, -1, 20, 1800, 1, 2, "4,5,6,7", "100,200,300");
        Path file = dir.resolve("timeline.csv");
        assertThat(CapacityTimeline.write(file, List.of(store, missed, sent), 1000)).isOne();
        var rows = Files.readAllLines(file);
        assertThat(rows).hasSize(3).allMatch(row -> row.split(",", -1).length == 22);
        assertThat(rows.get(1)).startsWith("hotB,12000000,12000001,,,,NOT_SENT,");
        assertThat(rows.get(2)).endsWith("202_OK,1,3,10,-1,20,1800,1,2,4,5,6,7,100,200,300");
    }

    @ParameterizedTest
    @ValueSource(ints = {280, 600, 1000, 1240})
    void plansExactlyThirtyFreshSocketsAcrossAllCampaignsPerSecond(int rate) {
        var fresh =
                IntStream.range(0, rate)
                        .filter(i -> CapacityGateway.newSocket(i, rate, 30))
                        .toArray();
        assertThat(fresh).hasSize(30);
        for (int i = 0; i < rate; i++) {
            assertThat(CapacityGateway.newSocket(i, rate, 0)).isFalse();
            if (rate == 600)
                assertThat(CapacityGateway.newSocket(i, rate, 30))
                        .isEqualTo(RoutingEvidence.fresh(i, 30));
        }
    }
}
