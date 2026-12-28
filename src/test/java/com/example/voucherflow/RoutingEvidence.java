package com.example.voucherflow;

import java.io.IOException;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * Isolated diagnostics only. No request bodies, raw paths, claim tickets, cookies or voucher codes.
 */
final class RoutingEvidence {
    private final String entry;
    private final int hot, store;
    private final boolean separateResults;
    private final int gateway;
    private final LongAdder resultRoleMismatch = new LongAdder();
    private final LongAdder bypassed = new LongAdder(), missingGateway = new LongAdder();
    private final LongAdder missingBackend = new LongAdder(), roleMismatch = new LongAdder();
    private final LongAdder receiptUrlsChecked = new LongAdder(),
            receiptUrlMismatch = new LongAdder();
    private final LongAdder missingResultId = new LongAdder(), duplicateResultId = new LongAdder();
    private final java.util.Set<String> resultIds = ConcurrentHashMap.newKeySet();
    private final Map<String, Long> backend = new ConcurrentHashMap<>();
    // Concurrent sends can share a nanoTime tick. Each planned event has its own flow, index and
    // offset.
    private final Map<QueuedClaimLoadCheck.Event, Hop> hops = new ConcurrentHashMap<>();
    private final Map<String, Long> counts = new ConcurrentHashMap<>();

    private record Hop(
            String route,
            String channel,
            String id,
            String gateway,
            String app,
            String timing,
            String accepted,
            String sequence,
            String thread,
            long peerSent,
            long peerReceived,
            String peerTiming) {}

    RoutingEvidence(String entry, int hot, int store) {
        this(entry, hot, store, false, 0);
    }

    RoutingEvidence(String entry, int hot, int store, boolean separateResults, int gateway) {
        this.separateResults = separateResults;
        this.gateway = gateway;
        this.entry = entry;
        this.hot = hot;
        this.store = store;
    }

    void receipt(String claimId, String statusUrl, String waitUrl) {
        if (!entry.equals("gateway")) return;
        receiptUrlsChecked.increment();
        String expected = "/hot/api/me/claims/" + claimId;
        if (!expected.equals(statusUrl) || !(expected + "/wait").equals(waitUrl))
            receiptUrlMismatch.increment();
    }

    private static long positive(String value) {
        try {
            return Math.max(0, Long.parseLong(value));
        } catch (NumberFormatException ignored) {
            return 0;
        }
    }

    void record(
            QueuedClaimLoadCheck.Event event,
            HttpRequest request,
            HttpHeaders headers,
            long sent,
            long received) {
        String path = request.uri().getPath();
        if (!path.startsWith("/api/") && !path.startsWith("/hot/")) return;
        int port = request.uri().getPort();
        String route =
                port == hot
                        ? "hot"
                        : port == store
                                ? "normal"
                                : headers.firstValue("X-VF-Route").orElse("missing");
        boolean result = path.contains("/me/claims/");
        if (result
                && separateResults
                && !headers.firstValue("X-VF-App-Role").orElse("").equals("result"))
            resultRoleMismatch.increment();
        if (event == null && !result) return;
        if (entry.equals("gateway")) {
            if (port != gateway) bypassed.increment();
            if (positive(headers.firstValue("X-VF-Gateway-At").orElse("")) == 0
                    || positive(headers.firstValue("X-VF-Gateway-Sequence").orElse("")) == 0)
                missingGateway.increment();
            String expectedRole =
                    result
                            ? (separateResults ? "result" : "hot")
                            : event.type().equals("queued") ? "hot" : "store";
            String role = headers.firstValue("X-VF-App-Role").orElse("");
            if (role.isBlank() || positive(headers.firstValue("X-VF-App-At").orElse("")) == 0)
                missingBackend.increment();
            if (!expectedRole.equals(role)) roleMismatch.increment();
            else backend.merge(role, 1L, Long::sum);
            if (result) {
                String id = headers.firstValue("X-VF-Request-Id").orElse("");
                if (id.isBlank()) missingResultId.increment();
                else if (!resultIds.add(id)) duplicateResultId.increment();
            }
        }
        String channel =
                headers.firstValue("X-VF-Channel")
                        .orElseGet(
                                () ->
                                        result
                                                ? "sql"
                                                : switch (event.type()) {
                                                    case "queued" -> "sql";
                                                    case "direct", "supplier" -> "direct";
                                                    default -> "other";
                                                });
        counts.merge((result ? "result" : "request") + "." + route, 1L, Long::sum);
        if (result) return;
        String timing = headers.firstValue("X-VF-App-Timing").orElse("-1,-1,-1,-1");
        // Monotonic offsets from the peer's HTTP dispatch. Reused connections have no connect
        // event.
        String peerTiming =
                String.join(
                        ",",
                        headers.firstValue("X-P0-New").orElse(""),
                        headers.firstValue("X-P0-Socket-Us").orElse(""),
                        headers.firstValue("X-P0-Connect-Us").orElse(""),
                        headers.firstValue("X-P0-Finish-Us").orElse(""),
                        headers.firstValue("X-P0-Headers-Us").orElse(""));
        hops.put(
                event,
                new Hop(
                        route,
                        channel,
                        headers.firstValue("X-VF-Request-Id").orElse(""),
                        headers.firstValue("X-VF-Gateway-At").orElse(""),
                        headers.firstValue("X-VF-App-At").orElse(""),
                        timing,
                        headers.firstValue("X-VF-Gateway-Accept")
                                .orElseGet(
                                        () ->
                                                headers.firstValue("X-VF-Gateway-Age")
                                                        .map(
                                                                age ->
                                                                        Long.toString(
                                                                                Long.parseLong(
                                                                                                headers.firstValue(
                                                                                                                "X-VF-Gateway-At")
                                                                                                        .orElseThrow())
                                                                                        - Long
                                                                                                .parseLong(
                                                                                                        age)))
                                                        .orElse("")),
                        headers.firstValue("X-VF-Gateway-Sequence").orElse(""),
                        headers.firstValue("X-VF-Gateway-Thread").orElse(""),
                        sent,
                        received,
                        peerTiming));
    }

    static boolean fresh(int index, int perSecond) {
        return perSecond == 30 && index % 20 == 9;
    }

    Map<String, Object> finish(
            Path report,
            List<QueuedClaimLoadCheck.Sample> samples,
            List<ClaimDeliveryEvidence.Arrival> arrivals,
            QueuedClaimLoadCheck.ClientClock clock,
            Map<Long, Long> firstSent,
            Map<Long, Long> firstResponse,
            Map<Long, Long> firstQueued,
            int freshPerSecond)
            throws IOException {
        var byUser = new HashMap<Long, ClaimDeliveryEvidence.Arrival>();
        for (var a : arrivals) byUser.put(a.userId(), a);
        int mismatches = 0;
        var ids = new java.util.HashSet<String>();
        long missingId = missingResultId.sum(),
                duplicateId = duplicateResultId.sum(),
                socketMismatch = 0;
        String expectedResult = entry.equals("single") ? "normal" : "hot";
        var wrongResults =
                counts.entrySet().stream()
                        .filter(
                                e ->
                                        e.getKey().startsWith("result.")
                                                && !e.getKey().equals("result." + expectedResult))
                        .mapToLong(Map.Entry::getValue)
                        .sum();
        var file = report.resolveSibling("routing-timeline.csv");
        try (var out = Files.newBufferedWriter(file)) {
            out.write(
                    "flow,plannedMs,sentMs,route,channel,requestId,gatewayMs,appMs,sessionUs,permitUs,borrowUs,commitUs,responseMs,status,issueCommitUpperMs,detailMs,acceptedSocketMs,socketRequest,gatewayThread,peerSentMs,peerReceivedMs,"
                            + "peerNew,peerSocketUs,peerConnectUs,peerFinishUs,peerHeadersUs,firstQueryMs,firstQueryResponseMs,"
                            + "queryQueuedMs,claimIndex,plannedNew\n");
            for (var s : samples) {
                boolean queued = s.event().type().equals("queued");
                var a = queued ? byUser.get(s.user()) : null;
                var h =
                        hops.getOrDefault(
                                s.event(),
                                new Hop(
                                        "missing",
                                        "unknown",
                                        "",
                                        "",
                                        "",
                                        "-1,-1,-1,-1",
                                        "",
                                        "",
                                        "",
                                        0,
                                        0,
                                        ",,,,"));
                if (h.id.isEmpty()) missingId++;
                else if (!ids.add(h.id) || resultIds.contains(h.id)) duplicateId++;
                if (!h.route.equals(queued ? expectedResult : "normal")) mismatches++;
                if (queued && freshPerSecond >= 0) {
                    boolean plannedNew = fresh(s.event().index(), freshPerSecond);
                    if (!h.peerTiming.startsWith(plannedNew ? "1," : "0,")
                            || (plannedNew ? positive(h.sequence) != 1 : positive(h.sequence) <= 1))
                        socketMismatch++;
                }
                out.write(
                        String.join(
                                        ",",
                                        s.event().type(),
                                        "" + s.plannedMs(),
                                        "" + s.startedMs(),
                                        h.route,
                                        h.channel,
                                        h.id,
                                        h.gateway,
                                        h.app,
                                        h.timing,
                                        "" + s.responseMs(),
                                        "" + s.status(),
                                        a == null || a.committedAtMs() == null
                                                ? ""
                                                : a.committedAtMs().toString(),
                                        a == null || a.firstDetailAtMs() == null
                                                ? ""
                                                : a.firstDetailAtMs().toString(),
                                        h.accepted,
                                        h.sequence,
                                        h.thread,
                                        h.peerSent > 0 ? Long.toString(h.peerSent) : "",
                                        h.peerReceived > 0 ? Long.toString(h.peerReceived) : "",
                                        h.peerTiming,
                                        queued ? epochMillis(clock, firstSent.get(s.user())) : "",
                                        queued
                                                ? epochMillis(clock, firstResponse.get(s.user()))
                                                : "",
                                        queued ? epochMillis(clock, firstQueued.get(s.user())) : "",
                                        queued ? Integer.toString(s.event().index()) : "",
                                        queued && freshPerSecond >= 0
                                                ? (fresh(s.event().index(), freshPerSecond)
                                                        ? "1"
                                                        : "0")
                                                : "")
                                + "\n");
            }
        }
        var evidence =
                new TreeMap<String, Object>(
                        Map.of(
                                "entry",
                                entry,
                                "counts",
                                new TreeMap<>(counts),
                                "misrouted",
                                mismatches + wrongResults,
                                "resultRoleMismatch",
                                resultRoleMismatch.sum(),
                                "missingId",
                                missingId,
                                "duplicateId",
                                duplicateId,
                                "timeline",
                                file.getFileName().toString()));
        evidence.put("backend", new TreeMap<>(backend));
        evidence.put("bypassed", bypassed.sum());
        evidence.put("missingGateway", missingGateway.sum());
        evidence.put("missingBackend", missingBackend.sum());
        evidence.put("roleMismatch", roleMismatch.sum());
        evidence.put("socketMismatch", socketMismatch);
        evidence.put("receiptUrlsChecked", receiptUrlsChecked.sum());
        evidence.put("receiptUrlMismatch", receiptUrlMismatch.sum());
        return evidence;
    }

    private static String epochMillis(QueuedClaimLoadCheck.ClientClock clock, Long nanos) {
        return nanos == null ? "" : Long.toString(clock.millis(nanos));
    }
}
