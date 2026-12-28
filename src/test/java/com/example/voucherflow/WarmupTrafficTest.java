package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.QueuedClaimLoadCheck.Sample;
import java.util.List;
import org.junit.jupiter.api.Test;

class WarmupTrafficTest {
    @Test
    void countsEachFirstCheckOnceEvenWithSeveralPostsInFlight() {
        var traffic =
                WarmupTraffic.summarize(
                        List.of(post(0, 70), post(40, 60), post(100, 120)),
                        List.of(50_000_000L, 115_000_000L, 120_000_000L));
        assertThat(traffic).isEqualTo(new WarmupTraffic(100, 50, 2, 2, true));
    }

    @Test
    void neitherOneLongResponseNorAQueryAfterCompletionProvesOverlap() {
        assertThat(
                        WarmupTraffic.summarize(List.of(post(0, 2000)), List.of(1_000_000_000L))
                                .observed())
                .isFalse();
        assertThat(WarmupTraffic.summarize(List.of(post(0, 25)), List.of(25_000_000L)).observed())
                .isFalse();
    }

    private static Sample post(long startMs, long endMs) {
        return new Sample(
                null,
                1,
                0,
                0,
                0,
                202,
                true,
                "OK",
                null,
                null,
                null,
                null,
                1,
                startMs * 1_000_000L,
                endMs * 1_000_000L);
    }
}
