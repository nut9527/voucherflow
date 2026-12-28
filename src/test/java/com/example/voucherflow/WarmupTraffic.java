package com.example.voucherflow;

import com.example.voucherflow.QueuedClaimLoadCheck.Sample;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/** 只使用实际发送时间。首查遇到在途 POST 且两种请求在同一 100 ms 桶发出，才算形成重叠。 */
record WarmupTraffic(
        long postSpanMs,
        long firstQueryAfterFirstPostMs,
        long firstQueriesDuringPost,
        int shared100msBuckets,
        boolean observed) {
    static WarmupTraffic summarize(List<Sample> posts, Collection<Long> firstQueries) {
        long start = posts.stream().mapToLong(Sample::sentNanos).min().orElseThrow();
        long last = posts.stream().mapToLong(Sample::sentNanos).max().orElseThrow();
        long first = firstQueries.stream().mapToLong(Long::longValue).min().orElseThrow();
        var bins =
                posts.stream().map(p -> bucket(start, p.sentNanos())).collect(Collectors.toSet());
        var queryBins =
                firstQueries.stream().map(t -> bucket(start, t)).collect(Collectors.toSet());
        bins.retainAll(queryBins);
        long active =
                firstQueries.stream()
                        .filter(
                                t ->
                                        posts.stream()
                                                .anyMatch(
                                                        p ->
                                                                p.sentNanos() <= t
                                                                        && t < p.receivedNanos()))
                        .count();
        return new WarmupTraffic(
                TimeUnit.NANOSECONDS.toMillis(last - start),
                TimeUnit.NANOSECONDS.toMillis(first - start),
                active,
                bins.size(),
                active > 0 && !bins.isEmpty());
    }

    private static long bucket(long start, long time) {
        return Math.floorDiv(time - start, 100_000_000L);
    }
}
