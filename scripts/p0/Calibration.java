package com.example.voucherflow;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.URI;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/** Open-loop calibration for the exact binary transport used by Routing. No business data. */
public final class Calibration {
    private static final String HEADER = "flow,id,plannedUs,dispatchUs,sentUs,peerSentMs,socketUs,connectUs,"
            + "finishUs,headersUs,peerReceivedMs,completedUs,sequence,acceptMs,receiveMs,writeMs,status,valid,bytes,error";
    private static final String[] FLOWS = {"claim", "direct", "read", "redeem", "supplier"};
    private static final String SESSION = "SESSION=" + "s".repeat(48);
    private static final String CSRF = "t".repeat(96);
    private final GatewayHttpTransport peer;
    private final int rate, seconds, waitMs, slots, closeEvery;
    private final Semaphore views;
    private final com.sun.management.OperatingSystemMXBean os =
            (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
    private final List<String> resourceSamples = new ArrayList<>();
    private long startNanos;

    private Calibration(GatewayHttpTransport peer, int rate, int seconds, int waitMs, int slots, int closeEvery) {
        this.peer = peer;
        this.rate = rate;
        this.seconds = seconds;
        this.waitMs = waitMs;
        this.slots = slots;
        this.closeEvery = closeEvery;
        views = new Semaphore(slots, true);
    }

    // The transport replaces the authority with the isolated fixture's verified address.
    private static HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1" + path));
    }

    private record Clock(double peer, double server, double error) {}
    private Clock sync() throws Exception {
        Clock best = null;
        for (int i = 0; i < 16; i++) {
            var health = request("/health").build();
            long low = System.currentTimeMillis();
            var reply = peer.send(health, false);
            long high = System.currentTimeMillis();
            if (reply.status() != 200) throw new IOException("Fixture not ready");
            double mid = (low + high) / 2.0;
            var sample = new Clock((reply.sent() + reply.received()) / 2.0 - mid,
                    reply.headers().firstValueAsLong("x-p0-receive-ms").orElseThrow() - mid,
                    (high - low) / 2.0 + 1);
            if (best == null || sample.error < best.error) best = sample;
        }
        return best;
    }

    private String stats() throws Exception {
        var reply = peer.send(request("/stats").build(), false);
        if (reply.status() != 200) throw new IOException("Missing fixture counters");
        return new String(reply.body(), StandardCharsets.UTF_8);
    }

    private long nowUs() {
        return (System.nanoTime() - startNanos) / 1000;
    }

    private void sampleResources() {
        resourceSamples.add(String.format(Locale.ROOT,
                "{\"atUs\":%d,\"hostCpu\":%.4f,\"driverCpu\":%.4f,\"freeBytes\":%d}",
                nowUs(), os.getCpuLoad(), os.getProcessCpuLoad(), os.getFreeMemorySize()));
    }

    private static final class Sample {
        final String flow;
        final int id;
        long planned, dispatch, sent, completed;
        long peerSent, peerReceived;
        int status, bytes;
        String socket = "", connect = "", finish = "", headers = "", sequence = "",
                accept = "", receive = "", write = "", error = "";
        boolean valid;

        Sample(String flow, int id, long planned) {
            this.flow = flow;
            this.id = id;
            this.planned = planned;
        }

        String row() {
            return String.join(",", flow, "" + id, "" + planned, "" + dispatch, "" + sent,
                    peerSent == 0 ? "" : "" + peerSent, socket, connect, finish, headers,
                    peerReceived == 0 ? "" : "" + peerReceived, "" + completed, sequence,
                    accept, receive, write, "" + status, valid ? "1" : "0", "" + bytes, error);
        }
    }

    private void call(Sample s) {
        s.dispatch = nowUs();
        boolean result = s.flow.equals("result");
        try {
            var builder = request("/" + s.flow + "/" + s.id).header("Cookie", SESSION);
            if (closeEvery > 0 && s.id % closeEvery == 0) builder.header("X-P0-Close", "1");
            if (result) {
                builder.header("X-P0-Wait-Ms", "" + waitMs).header("X-Claim-Ticket", "p0-" + s.id);
            } else if (!s.flow.equals("read")) {
                var body = s.flow.equals("redeem") ? HttpRequest.BodyPublishers.ofString(
                        "{\"code\":\"p0-fixture\",\"storeId\":101}") : HttpRequest.BodyPublishers.noBody();
                builder.header("X-CSRF-TOKEN", CSRF).header("Content-Type", "application/json").POST(body);
            }
            var request = builder.build();
            s.sent = nowUs();
            var r = peer.send(request, result);
            s.completed = nowUs();
            s.peerSent = r.sent();
            s.peerReceived = r.received();
            s.status = r.status();
            s.bytes = r.body().length;
            var h = r.headers();
            s.socket = h.firstValue("x-p0-socket-us").orElse("");
            s.connect = h.firstValue("x-p0-connect-us").orElse("");
            s.finish = h.firstValue("x-p0-finish-us").orElse("");
            s.headers = h.firstValue("x-p0-headers-us").orElse("");
            s.sequence = h.firstValue("x-p0-sequence").orElse("");
            s.accept = h.firstValue("x-p0-accept-ms").orElse("");
            s.receive = h.firstValue("x-p0-receive-ms").orElse("");
            s.write = h.firstValue("x-p0-write-ms").orElse("");
            int expected = switch (s.flow) {
                case "claim", "supplier" -> 202;
                case "direct" -> 201;
                default -> 200;
            };
            String json = new String(r.body(), StandardCharsets.UTF_8);
            s.valid = s.status == expected && json.startsWith("{\"id\":" + s.id + ",\"code\":\"OK\"")
                    && !s.sequence.isEmpty() && !s.accept.isEmpty() && !s.receive.isEmpty() && !s.write.isEmpty()
                    && (!result || (json.contains("\"status\":\"FULFILLED\"") && json.contains("\"redemptionCode\":")))
                    && (!s.flow.equals("claim") || json.contains("\"resultWaitUrl\":"));
            if (!s.valid) s.error = s.status == 0 ? "transport" : "invalid";
        } catch (Exception e) {
            s.completed = nowUs();
            s.error = e.getClass().getSimpleName();
        }
    }

    private Sample[] plan(int duration, int claimRate, boolean store) {
        int[] rates = {claimRate, 30, 20, 10, 2};
        var events = new Sample[duration * (claimRate + (store ? 62 : 0))];
        int next = 0;
        for (int i = 0; i < (store ? FLOWS.length : 1); i++) {
            int n = rates[i] * duration;
            int[] planned = new int[duration];
            for (int j = 0; j < n; j++) {
                // Center each arrival in its own interval. Only the two outer boundaries of
                // the complete claim window need a margin for millisecond peer timestamps.
                int second = j / rates[i];
                int lead = i == 0 && second == 0 ? 5000 : 0;
                int tail = i == 0 && second == duration - 1 ? 5000 : 0;
                long at = second * 1_000_000L + lead
                        + (2L * (j % rates[i]) + 1) * (1_000_000L - lead - tail) / (2L * rates[i]);
                planned[(int) (at / 1_000_000L)]++;
                events[next++] = new Sample(FLOWS[i], j + 1, at);
            }
            for (int count : planned)
                if (count != rates[i]) throw new IllegalStateException("Invalid arrival plan for " + FLOWS[i]);
        }
        Arrays.sort(events, Comparator.comparingLong(s -> s.planned));
        return events;
    }

    private long exercise(Sample[] events, Sample[] results) throws Exception {
        var done = new CountDownLatch(events.length);
        long start = System.currentTimeMillis() + 250;
        startNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(start - System.currentTimeMillis());
        long next = 10_000_000L;
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (var event : events) {
                long until = startNanos + event.planned * 1000;
                ArrivalPacer.awaitArrival(until);
                if (event.planned >= next) {
                    System.out.println("P0 sent plan second=" + (next / 1_000_000) + " remaining=" + done.getCount());
                    next += 10_000_000L;
                }
                pool.execute(() -> {
                    try {
                        call(event);
                        if (event.flow.equals("claim") && event.valid) {
                            var read = new Sample("result", event.id, event.completed);
                            results[event.id - 1] = read;
                            try {
                                if (!views.tryAcquire(45, TimeUnit.SECONDS)) {
                                    read.error = "result_queue_timeout";
                                    return;
                                }
                            } catch (InterruptedException ex) {
                                Thread.currentThread().interrupt();
                                read.error = "interrupted";
                                return;
                            }
                            try { call(read); } finally { views.release(); }
                        }
                    } finally {
                        done.countDown();
                    }
                });
            }
            if (!done.await(65, TimeUnit.SECONDS)) {
                pool.shutdownNow();
                throw new IOException("Timed out draining calibration requests");
            }
        }
        return start;
    }

    private void run(Path directory, String engine, String path) throws Exception {
        sync();
        var warm = plan(1, 200, false);
        var warmResults = new Sample[200];
        exercise(warm, warmResults);
        if (Arrays.stream(warm).anyMatch(s -> !s.valid)
                || Arrays.stream(warmResults).anyMatch(s -> s == null || !s.valid))
            throw new IOException("Fixture warmup failed");
        var events = plan(seconds, rate, true);
        var results = new Sample[rate * seconds];
        sampleResources();
        resourceSamples.clear();
        String before = stats();
        var clock = sync();
        var process = ProcessHandle.current();
        var cpu = process.info().totalCpuDuration().orElse(Duration.ZERO);
        long start;
        try (var monitor = Executors.newSingleThreadScheduledExecutor()) {
            var task = monitor.scheduleAtFixedRate(this::sampleResources, 1, 1, TimeUnit.SECONDS);
            try { start = exercise(events, results); }
            finally { task.cancel(false); }
        }
        long cpuMs = process.info().totalCpuDuration().orElse(Duration.ZERO).minus(cpu).toMillis();
        var last = sync();
        String after = stats();
        String metadata = String.format(Locale.ROOT, """
                {
                  "rate":%d,"seconds":%d,"waitMs":%d,"slots":%d,"closeEvery":%d,
                  "engine":"%s","path":"%s","startMs":%d,"driverCpuMs":%d,
                  "peerOffsetMs":%.1f,"serverOffsetMs":%.1f,"clockErrorMs":%.1f,
                  "endPeerOffsetMs":%.1f,"endServerOffsetMs":%.1f,"endClockErrorMs":%.1f,
                  "before":%s,"after":%s,"resources":%s
                }
                """, rate, seconds, waitMs, slots, closeEvery, engine, path, start, cpuMs,
                clock.peer, clock.server, clock.error, last.peer, last.server, last.error, before, after, resourceSamples);
        Files.writeString(directory.resolve("run.json"), metadata, StandardOpenOption.CREATE_NEW);
        try (var out = Files.newBufferedWriter(directory.resolve("timeline.csv"), StandardOpenOption.CREATE_NEW)) {
            out.write(HEADER);
            out.newLine();
            for (var group : List.of(events, results)) {
                for (var s : group) {
                    if (s == null) continue;
                    out.write(s.row());
                    out.newLine();
                }
            }
        }
    }

    public static void main(String[] args) throws Exception {
        // All endpoints are selected by the test harness, never forwarded from request data.
        String engine = args[0], path = args[1];
        try (var peer = GatewayHttpTransport.start(path, Path.of(args[2]), "eclipse-temurin:21-jre",
                args[3], Integer.parseInt(args[4]), engine)) {
            new Calibration(peer, Integer.parseInt(args[5]), Integer.parseInt(args[6]), Integer.parseInt(args[7]),
                    Integer.parseInt(args[8]), Integer.parseInt(args[9])).run(Path.of(args[10]), engine, path);
        }
    }
}
