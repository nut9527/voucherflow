package com.example.voucherflow;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.URI;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/** Fixed responses, same arrival clock and binary HTTP peer as the real Routing runs. */
public final class GatewayLoad {
    private static final String HEADER = "flow,id,plannedUs,dispatchUs,peerMs,socketUs,connectUs,finishUs,headersUs,"
            + "newSocket,sequence,acceptMs,gatewayMs,forwardMs,backendMs,writeMs,receivedMs,doneUs,role,status,valid,trace,bytes";
    private static final String[] FLOWS = {"claim", "direct", "read", "redeem", "supplier"};
    private static final int[] RATES = {600, 30, 20, 10, 2};
    private final GatewayHttpTransport peer;
    private final Semaphore queries = new Semaphore(96, true);
    private final boolean nginx, fixed;
    private final int hotSeconds, leadSeconds, totalSeconds;
    private final com.sun.management.OperatingSystemMXBean os =
            (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
    private final List<String> samples = new ArrayList<>();
    private long origin;

    private GatewayLoad(GatewayHttpTransport peer, String gateway, int fresh, boolean smoke) {
        this.peer = peer;
        nginx = gateway.equals("nginx");
        fixed = fresh == 30;
        hotSeconds = smoke ? 1 : 10;
        leadSeconds = smoke ? 1 : 20;
        totalSeconds = smoke ? 3 : 60;
    }

    private static HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1" + path));
    }

    private record Clock(double peerMs, double backendMs, double errorMs, String stats) {}
    private Clock sync() throws Exception {
        Clock best = null;
        for (int i = 0; i < 16; ++i) {
            var probe = request("/p1/stats").build();
            long low = System.currentTimeMillis();
            var reply = peer.send(probe, false);
            long high = System.currentTimeMillis();
            if (reply.status() != 200) throw new IOException("Backend stats failed " + reply.status());
            var json = new String(reply.body(), StandardCharsets.UTF_8);
            long at = Long.parseLong(json.substring(json.lastIndexOf(':') + 1, json.length() - 1));
            double mid = (low + high) / 2.0;
            var c = new Clock((reply.sent() + reply.received()) / 2.0 - mid, at - mid, (high - low) / 2.0 + 1, json);
            if (best == null || c.errorMs < best.errorMs) best = c;
        }
        return best;
    }

    private record Event(String flow, int id, long plannedUs) {}
    private record Result(long end, String row) {}
    private long nowUs() { return (System.nanoTime() - origin) / 1000; }

    private Result call(Event event, boolean warm) throws Exception {
        var flow = event.flow;
        int id = event.id;
        boolean result = flow.equals("result"), claim = flow.equals("claim");
        String key = Integer.toHexString(id);
        key = "0".repeat(32 - key.length()) + key;
        String uuid = "00000000-0000-4000-8000-" + key.substring(20);
        String url = "/hot/api/me/claims/" + uuid + "/wait";
        String path = switch (flow) {
            case "claim" -> (nginx ? "/hot" : "") + "/api/campaigns/10001/claim";
            case "direct" -> "/api/campaigns/10002/claim";
            case "supplier" -> "/api/campaigns/10003/claim";
            case "read" -> "/api/me/vouchers/101";
            case "redeem" -> "/api/redemptions";
            case "result" -> url + "?includeVoucher=true";
            default -> throw new IllegalArgumentException(flow);
        };
        var builder = request(path).header("X-P0-Flow", flow).header("X-P0-Id", Integer.toString(id))
                .header("Cookie", "SESSION=p1-synthetic");
        if (result) builder.header("X-Claim-Ticket", "p0-fixture-" + key);
        else if (!flow.equals("read")) builder.header("X-CSRF-Token", "p1-csrf").header("Content-Type", "application/json")
                .POST(flow.equals("redeem") ? HttpRequest.BodyPublishers.ofString("{\"storeId\":101,\"code\":\"p1\"}")
                        : HttpRequest.BodyPublishers.noBody());
        var req = builder.build();
        long dispatch = nowUs();
        var rep = claim && !warm ? peer.sendClaim(req, fixed && (id - 1) % 20 == 9) : peer.send(req, result);
        long end = nowUs();
        var h = rep.headers();
        var body = new String(rep.body(), StandardCharsets.UTF_8);
        String trace = h.firstValue("x-vf-request-id").orElse("");
        int code = switch (flow) { case "claim", "supplier" -> 202; case "direct" -> 201; default -> 200; };
        boolean valid = rep.status() == code && body.startsWith("{\"id\":" + id + ",\"code\":\"OK\"")
                && trace.matches("[a-f0-9-]{32,36}") && trace.equals(h.firstValue("x-p0-trace").orElse(""))
                && (!claim || (body.contains("\"resultWaitUrl\":\"" + url + "\"")
                    && body.contains("\"ticket\":\"p0-fixture-" + key + "\"")))
                && (!result || (body.contains("\"claimId\":\"" + uuid + "\"") && body.contains("\"status\":\"FULFILLED\"")
                    && body.contains("\"redemptionCode\":\"P0-" + key + "\"")));
        if (!valid) throw new IOException("Invalid response " + flow + "/" + id + " status=" + rep.status());
        String row = String.join(",", flow, "" + id, "" + event.plannedUs, "" + dispatch, "" + rep.sent(),
                h.firstValue("x-p0-socket-us").orElse(""), h.firstValue("x-p0-connect-us").orElse(""),
                h.firstValue("x-p0-finish-us").orElse(""), h.firstValue("x-p0-headers-us").orElse(""),
                h.firstValue("x-p0-new").orElse(""), h.firstValue("x-vf-gateway-sequence").orElse(""),
                h.firstValue("x-vf-gateway-accept").orElseGet(() -> h.firstValue("x-p0-accept").orElse("")),
                h.firstValue("x-p0-gateway").orElse(""), h.firstValue("x-p0-forward").orElse(""),
                h.firstValue("x-p0-backend").orElse(""), h.firstValue("x-p0-write").orElse(""),
                "" + rep.received(), "" + end, h.firstValue("x-p0-role").orElse(""), "" + rep.status(), "1", trace,
                "" + rep.body().length);
        return new Result(end, row);
    }

    private List<Event> plan(boolean warm) {
        var events = new ArrayList<Event>();
        for (int j = 0; j < (warm ? 1 : FLOWS.length); ++j) {
            int n = warm ? 200 : RATES[j] * (j == 0 ? hotSeconds : totalSeconds);
            for (int i = 0; i < n; ++i) {
                long us = (j == 0 && !warm ? leadSeconds * 1_000_000L : 0L) + i * 1_000_000L / RATES[j];
                events.add(new Event(FLOWS[j], (warm ? 900001 : 1) + i, us));
            }
        }
        events.sort(Comparator.comparingLong(Event::plannedUs));
        return events;
    }

    private long exercise(boolean warm, List<String> rows) throws Exception {
        var events = plan(warm);
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var tasks = new ArrayList<java.util.concurrent.Future<List<String>>>();
            long start = System.currentTimeMillis() + 250;
            origin = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(start - System.currentTimeMillis());
            for (var event : events) {
                ArrivalPacer.awaitArrival(origin + event.plannedUs * 1000L);
                tasks.add(clients.submit(() -> {
                    var first = call(event, warm);
                    if (!event.flow.equals("claim")) return List.of(first.row);
                    queries.acquire();
                    try {
                        var read = call(new Event("result", event.id, first.end), warm);
                        return List.of(first.row, read.row);
                    } finally { queries.release(); }
                }));
            }
            for (var task : tasks) rows.addAll(task.get());
            return start;
        }
    }

    private void run(Path dir) throws Exception {
        sync();
        exercise(true, new ArrayList<>());
        if (!peer.prepareClaims().equals("22.14.0")) throw new IOException("P0 client version mismatch");
        var before = sync();
        var rows = new ArrayList<String>();
        long start;
        os.getCpuLoad();
        try (var monitor = Executors.newSingleThreadScheduledExecutor()) {
            var job = monitor.scheduleAtFixedRate(() -> samples.add(String.format(Locale.ROOT,
                    "{\"ms\":%d,\"cpu\":%.4f,\"driver\":%.4f,\"free\":%d}", nowUs()/1000,
                    os.getCpuLoad(), os.getProcessCpuLoad(), os.getFreeMemorySize())), 1, 1, TimeUnit.SECONDS);
            try { start = exercise(false, rows); } finally { job.cancel(false); }
        }
        var after = sync();
        Files.writeString(dir.resolve("run.json"), String.format(Locale.ROOT, """
                {"startMs":%d,"seconds":%d,"hotSeconds":%d,"leadSeconds":%d,"fresh":%d,"querySlots":96,
                 "peerMs":%.1f,"backendMs":%.1f,"errorMs":%.1f,"endPeerMs":%.1f,"endBackendMs":%.1f,"endErrorMs":%.1f,
                 "before":%s,"after":%s,"resources":%s}
                """, start, totalSeconds, hotSeconds, leadSeconds, fixed ? 30 : 0,
                before.peerMs, before.backendMs, before.errorMs, after.peerMs, after.backendMs, after.errorMs,
                before.stats, after.stats, samples), StandardOpenOption.CREATE_NEW);
        rows.addFirst(HEADER);
        Files.write(dir.resolve("timeline.csv"), rows, StandardOpenOption.CREATE_NEW);
    }

    public static void main(String[] args) throws Exception {
        try (var peer = GatewayHttpTransport.start(args[1], null, null, args[2], Integer.parseInt(args[3]), "node")) {
            new GatewayLoad(peer, args[0], Integer.parseInt(args[4]), args[5].equals("smoke")).run(Path.of(args[6]));
        }
    }
}
