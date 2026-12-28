package com.example.voucherflow;

import com.example.voucherflow.ClaimDeliveryEvidence.Latencies;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Test-only HTTP/1.1 POST and result GET observations. Never retain URLs, cookies or exception
 * messages.
 */
final class ClientTransportDiagnostics implements AutoCloseable {
    private final long hotStartNanos;
    private final QueuedClaimLoadCheck.ClientClock clock;
    private final AtomicInteger inFlight = new AtomicInteger();
    private final ConcurrentLinkedQueue<Exchange> exchanges = new ConcurrentLinkedQueue<>();
    private final List<TcpProbe> probes = new ArrayList<>();
    private final java.util.concurrent.ScheduledExecutorService sampler;

    ClientTransportDiagnostics(
            long hotStartNanos, QueuedClaimLoadCheck.ClientClock clock, int hotApiPort) {
        this.hotStartNanos = hotStartNanos;
        this.clock = clock;
        if (hotApiPort == 0) {
            sampler = null;
            return;
        }
        // Separate bare loopback connect. No requests, retries, or changes to the actual HTTP
        // client.
        var endpoint = new InetSocketAddress("127.0.0.1", hotApiPort);
        sampler =
                Executors.newSingleThreadScheduledExecutor(
                        Thread.ofPlatform().daemon().name("vf-load-tcp").factory());
        sampler.scheduleWithFixedDelay(
                () -> {
                    long start = System.nanoTime();
                    long connected;
                    try (var socket = new Socket()) {
                        socket.connect(endpoint, 1_000);
                        connected = System.nanoTime();
                    } catch (IOException | RuntimeException error) {
                        probes.add(
                                new TcpProbe(
                                        offset(start),
                                        elapsed(start, System.nanoTime()),
                                        classify(error)));
                        return;
                    }
                    probes.add(new TcpProbe(offset(start), elapsed(start, connected), null));
                },
                0,
                QueuedClaimLoadCheck.DOCKER_PEERS ? 500 : 1_000,
                TimeUnit.MILLISECONDS);
    }

    record TcpProbe(long relativeMs, double connectMs, String failure) {}

    private long offset(long nanos) {
        return Math.floorDiv(nanos - hotStartNanos, 1_000_000L);
    }

    private static double elapsed(long start, long end) {
        return (end - start) / 1_000_000.0;
    }

    Exchange begin(String method, long start) {
        return new Exchange(method, start, inFlight.incrementAndGet());
    }

    final class Exchange implements HttpResponse.BodyHandler<String> {
        final String method;
        final long start;
        final int active;
        long headers, end;
        String marker, failure;

        private Exchange(String method, long start, int active) {
            this.method = method;
            this.start = start;
            this.active = active;
        }

        @Override
        public HttpResponse.BodySubscriber<String> apply(HttpResponse.ResponseInfo info) {
            headers = System.nanoTime();
            marker = info.headers().firstValue("X-VF-Load-Entry").orElse(null);
            return HttpResponse.BodyHandlers.ofString().apply(info);
        }

        void finish(long received, Throwable error) {
            inFlight.decrementAndGet();
            end = received;
            if (error != null) failure = classify(error);
            exchanges.add(this);
        }
    }

    static String classify(Throwable error) {
        var chain = new ArrayList<String>();
        String category = "UNCLASSIFIED";
        for (int i = 0; error != null && i < 8; i++, error = error.getCause()) {
            chain.add(error.getClass().getSimpleName());
            String message = String.valueOf(error.getMessage()).toLowerCase(Locale.ROOT);
            if (message.contains("refused") || message.contains("拒绝")) category = "REFUSED";
            else if (message.contains("address already in use") || message.contains("地址已在使用"))
                category = "IN_USE";
            else if (message.contains("cannot assign requested address")
                    || message.contains("无法分配请求的地址")) category = "ADDRESS_UNAVAILABLE";
            else if (message.contains("no buffer space") || message.contains("缓冲区空间"))
                category = "NO_BUFFER";
            else if (message.contains("timed out")
                    || message.contains("超时")
                    || error instanceof java.net.http.HttpTimeoutException) category = "TIMEOUT";
            else if (message.contains("reset") || message.contains("重置")) category = "RESET";
            else if (message.contains("header parser received no bytes"))
                category = "NO_RESPONSE_HEADERS";
            else if (message.contains("fixed content-length")
                    || message.contains("chunked transfer encoding"))
                category = "INCOMPLETE_RESPONSE";
        }
        return String.join("/", chain) + "/" + category;
    }

    record Summary(
            int sent,
            int first,
            int reuse,
            int withoutMarker,
            int peakHotInFlightAtStart,
            Latencies firstToEntryUpperMs,
            Latencies reuseToEntryUpperMs,
            Latencies toHeadersMs,
            Latencies headersToBodyMs,
            Latencies failureMs,
            Map<String, Integer> errors) {}

    private static final class Group {
        int sent, first, reuse, peak;
        final List<Long> firstEntry = new ArrayList<>(), reuseEntry = new ArrayList<>();
        final List<Long> headers = new ArrayList<>(),
                body = new ArrayList<>(),
                failed = new ArrayList<>();
        final Map<String, Integer> errors = new TreeMap<>();

        void add(Exchange x, long sentAt, CommitClockEvidence.Bounds peer) {
            sent++;
            peak = Math.max(peak, x.active);
            if (x.failure != null) {
                errors.merge(x.failure, 1, Integer::sum);
                failed.add(Math.ceilDiv(x.end - x.start, 1_000_000L));
            }
            if (x.marker == null) return;
            boolean fresh = x.marker.startsWith("first ");
            if (!fresh && !x.marker.startsWith("reuse ")) return;
            long epoch;
            try {
                epoch = Long.parseLong(x.marker.substring(6));
            } catch (NumberFormatException malformed) {
                return;
            }
            if (fresh) first++;
            else reuse++;
            if (peer.valid() && peer.latest(epoch) >= sentAt)
                (fresh ? firstEntry : reuseEntry).add(peer.latest(epoch) - sentAt);
        }

        Summary summary() {
            return new Summary(
                    sent,
                    first,
                    reuse,
                    sent - first - reuse,
                    peak,
                    Latencies.of(firstEntry),
                    Latencies.of(reuseEntry),
                    Latencies.of(headers),
                    Latencies.of(body),
                    Latencies.of(failed),
                    errors);
        }
    }

    record Report(Map<Long, Map<String, Summary>> bySecond, List<TcpProbe> loopbackTcp) {}

    Report report(CommitClockEvidence.Bounds peer) {
        var groups = new TreeMap<Long, Map<String, Group>>();
        for (var x : exchanges) {
            var group =
                    groups.computeIfAbsent(
                                    Math.floorDiv(offset(x.start), 1000),
                                    ignored -> new TreeMap<>())
                            .computeIfAbsent(x.method, ignored -> new Group());
            group.add(x, clock.millis(x.start), peer);
            if (x.headers != 0) {
                group.headers.add(Math.ceilDiv(x.headers - x.start, 1_000_000L));
                if (x.failure == null) group.body.add(Math.ceilDiv(x.end - x.headers, 1_000_000L));
            }
        }
        var result = new TreeMap<Long, Map<String, Summary>>();
        groups.forEach(
                (second, methods) -> {
                    var summaries = new TreeMap<String, Summary>();
                    methods.forEach((method, group) -> summaries.put(method, group.summary()));
                    result.put(second, summaries);
                });
        return new Report(result, List.copyOf(probes));
    }

    @Override
    public void close() {
        if (sampler != null) sampler.close();
    }
}
