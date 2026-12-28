package com.example.voucherflow;

import static com.example.voucherflow.queue.ClaimIngressTiming.Stage.*;

import com.example.voucherflow.queue.ClaimIngressTiming.Stage;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

final class QueuedIngressDiagnostics {
    static final Pattern ROUTE =
            Pattern.compile("VF_CLAIM_ROUTE (\\d+) (\\d+) (\\d+) \\[([0-9, ]+)\\]$");

    private static final Pattern FAILURE =
            Pattern.compile(
                    "VF_RECEIPT_FAILURE (SESSION_BEFORE_FLUSH|SESSION_AFTER_FLUSH|WRITE|FLUSH|CHAIN|STATUS|NO_WRITE) $");

    static Map<String, Object> report(
            Path log,
            long campaign,
            List<QueuedClaimLoadCheck.Sample> requests,
            CommitClockEvidence.Bounds clock,
            long windowStartMs,
            Map<Long, QueuedClaimLoadCheck.Decision> decisions)
            throws IOException {
        try (var lines = Files.lines(log, StandardCharsets.ISO_8859_1)) {
            return report(lines::iterator, campaign, requests, clock, windowStartMs, decisions);
        }
    }

    // Keep raw source timestamps. Resource gauges are diagnostic samples, never commit evidence.
    record ResourceSample(long sourceEpochMs, long relativeMs, JsonNode metrics) {}

    record ResourceCoverage(
            boolean clockValid,
            int count,
            Long firstMs,
            Long lastMs,
            Long maxGapMs,
            int gapsOver1500Ms,
            int backwards) {}

    record ResourceWindow(
            long throughRelativeMs,
            Map<String, List<ResourceSample>> samples,
            Map<String, ResourceCoverage> coverage) {
        Map<String, List<ResourceSample>> opening() {
            var opening = new LinkedHashMap<String, List<ResourceSample>>();
            samples.forEach(
                    (name, values) ->
                            opening.put(
                                    name,
                                    values.stream().filter(s -> s.relativeMs <= 12_000).toList()));
            return opening;
        }
    }

    // Include boundary gaps so a stalled or missing sampler at the end of the run is visible.
    private static ResourceCoverage coverage(List<ResourceSample> samples, long throughMs) {
        long previous = -2_000, maxGap = 0;
        int gaps = 0, backwards = 0;
        for (var sample : samples) {
            long gap = sample.relativeMs - previous;
            if (gap < 0) backwards++;
            if (gap > 1_500) gaps++;
            maxGap = Math.max(maxGap, gap);
            previous = sample.relativeMs;
        }
        long tail = throughMs - previous;
        if (tail > 1_500) gaps++;
        return new ResourceCoverage(
                true,
                samples.size(),
                samples.isEmpty() ? null : samples.getFirst().relativeMs,
                samples.isEmpty() ? null : previous,
                Math.max(maxGap, tail),
                gaps,
                backwards);
    }

    static ResourceWindow resources(
            List<Path> logs,
            long windowStartMs,
            long drainEndMs,
            CommitClockEvidence.Bounds peerClock,
            CommitClockEvidence.Bounds hostClock,
            ObjectMapper json)
            throws IOException {
        var result = new LinkedHashMap<String, List<ResourceSample>>();
        var coverage = new LinkedHashMap<String, ResourceCoverage>();
        long throughMs = drainEndMs - windowStartMs;
        var pattern = Pattern.compile("VF_LOAD_RESOURCES (\\d+) (\\{.*})$");
        for (var file : logs) {
            String name = file.getFileName().toString();
            // The store API runs on the driver's host, even in Docker peer mode.
            var clock = name.equals("queued-store-api.log") ? hostClock : peerClock;
            if (!clock.valid()) {
                result.put(name, List.of());
                coverage.put(name, new ResourceCoverage(false, 0, null, null, null, 0, 0));
                continue;
            }
            long offset = (clock.lowerClientOffsetMs() + clock.upperClientOffsetMs()) / 2;
            var samples = new ArrayList<ResourceSample>();
            try (var reader = Files.newBufferedReader(file, StandardCharsets.ISO_8859_1)) {
                for (String line; (line = reader.readLine()) != null; ) {
                    var marker = pattern.matcher(line);
                    if (!marker.find()) continue;
                    long epochMs = Long.parseLong(marker.group(1));
                    long relativeMs = epochMs + offset - windowStartMs;
                    if (relativeMs < -2_000 || relativeMs > throughMs) continue;
                    samples.add(
                            new ResourceSample(
                                    epochMs, relativeMs, json.readTree(marker.group(2))));
                }
            }
            result.put(name, samples);
            coverage.put(name, coverage(samples, throughMs));
        }
        return new ResourceWindow(throughMs, result, coverage);
    }

    static Map<String, Object> report(
            Iterable<String> lines,
            long campaign,
            List<QueuedClaimLoadCheck.Sample> requests,
            CommitClockEvidence.Bounds clock,
            long windowStartMs) {
        return report(lines, campaign, requests, clock, windowStartMs, Map.of());
    }

    record ReceiptException(String stage, int routeStatus, String clientOutcome, String ledger) {}

    static Map<String, Object> report(
            Iterable<String> lines,
            long campaign,
            List<QueuedClaimLoadCheck.Sample> requests,
            CommitClockEvidence.Bounds clock,
            long windowStartMs,
            Map<Long, QueuedClaimLoadCheck.Decision> decisions) {
        var byUser = new HashMap<Long, QueuedClaimLoadCheck.Sample>();
        var exceptions = new LinkedHashMap<ReceiptException, Integer>();
        var accepted = new Group();
        var rejected = new Group();
        var slowest = new Group();
        var receipts = new ReceiptDiagnostics();
        var sessions = new SessionOpeningDiagnostics(windowStartMs);
        var opening = new TreeMap<Long, Group>();
        var tail =
                requests.stream()
                        .filter(QueuedClaimLoadCheck.Sample::valid)
                        .sorted(
                                Comparator.comparingLong(
                                                (QueuedClaimLoadCheck.Sample r) ->
                                                        r.responseMs() - r.startedMs())
                                        .reversed())
                        .limit(
                                (requests.stream()
                                                        .filter(QueuedClaimLoadCheck.Sample::valid)
                                                        .count()
                                                + 19)
                                        / 20)
                        .map(QueuedClaimLoadCheck.Sample::user)
                        .collect(java.util.stream.Collectors.toSet());
        slowest.requests = tail.size();
        for (var request : requests) {
            if (request.startedMs() == 0) continue;
            sessions.sent(request);
            byUser.put(request.user(), request);
            (request.valid() ? accepted : rejected).requests++;
            long second = Math.floorDiv(request.plannedMs() - windowStartMs, 1000);
            if (request.valid() && second >= 0 && second < 10)
                opening.computeIfAbsent(second, ignored -> new Group()).requests++;
        }
        var matched = new HashSet<Long>();
        String connection = "UNVERIFIED";
        int duplicates = 0;
        for (String line : lines) {
            if (line.endsWith("VF_SESSION_REDIS ISOLATED")
                    || line.endsWith("VF_SESSION_REDIS SHARED")) {
                String observed = line.substring(line.lastIndexOf(' ') + 1);
                connection =
                        "UNVERIFIED".equals(connection) || observed.equals(connection)
                                ? observed
                                : "CONFLICT";
                continue;
            }
            var m = ROUTE.matcher(line);
            if (!m.find() || Long.parseLong(m.group(1)) != campaign) continue;
            var request = byUser.get(Long.parseLong(m.group(2)));
            if (request == null) continue;
            if (!matched.add(request.user())) {
                duplicates++;
                continue;
            }
            var groups = new ArrayList<Group>(3);
            groups.add(request.valid() ? accepted : rejected);
            var bucket = opening.get(Math.floorDiv(request.plannedMs() - windowStartMs, 1000));
            if (request.valid() && bucket != null) groups.add(bucket);
            if (tail.contains(request.user())) groups.add(slowest);
            long[] t = Arrays.stream(m.group(4).split(", ")).mapToLong(Long::parseLong).toArray();
            if (t.length != Stage.values().length
                    && t.length != INBOX_COMMITTED.ordinal() + 1
                    && t.length != RESPONSE.ordinal() + 1) {
                for (var group : groups) group.mismatches++;
                continue;
            }
            int serverStatus = Integer.parseInt(m.group(3));
            var times = Arrays.copyOf(t, Stage.values().length);
            if (times[INBOX_COMMITTED.ordinal()] != 0
                    && (!request.valid() || line.contains("VF_RECEIPT_FAILURE "))) {
                var marker = FAILURE.matcher(line).region(0, m.start());
                String stage = marker.find() ? marker.group(1) : "UNOBSERVED";
                if (!"UNOBSERVED".equals(stage))
                    sessions.failure(request, line, marker.start(), stage);
                var decision = decisions.get(request.user());
                String ledger =
                        decision == null
                                ? "NO_DECISION"
                                : decision.voucher() == null
                                        ? "NO_VOUCHER"
                                        : decision.usableAndOwned()
                                                ? "OWNED_VOUCHER"
                                                : "VOUCHER_MISMATCH";
                String outcome =
                        request.valid()
                                ? "VALID_RECEIPT"
                                : request.status() == 0
                                        ? request.code()
                                        : request.status() == 202
                                                ? "INVALID_202"
                                                : "HTTP_" + request.status();
                exceptions.merge(
                        new ReceiptException(stage, serverStatus, outcome, ledger),
                        1,
                        Integer::sum);
            }
            if (request.valid()
                    && request.status() == 202
                    && serverStatus == 202
                    && times[INBOX_COMMITTED.ordinal()] != 0)
                sessions.success(
                        request,
                        receipts.add(
                                line,
                                m.start(),
                                request.plannedMs() - windowStartMs,
                                tail.contains(request.user())));
            for (var group : groups) {
                if (serverStatus != request.status())
                    group.statusDifferences.merge(
                            serverStatus + "/" + request.code(), 1, Integer::sum);
                group.traces++;
                addStages(group, request, times, clock);
            }
        }
        var seconds = new TreeMap<Long, Object>();
        opening.forEach((second, group) -> seconds.put(second, group.summary()));
        return Map.of(
                "accepted",
                accepted.summary(),
                "notAccepted",
                rejected.summary(),
                "openingAcceptedBySecond",
                seconds,
                "slowestFivePercentAccepted",
                slowest.summary(),
                "duplicateTraces",
                duplicates,
                "receiptExceptions",
                exceptions.entrySet().stream()
                        .map(e -> Map.of("outcome", e.getKey(), "count", e.getValue()))
                        .toList(),
                "receiptTimings",
                receipts.summary(accepted.requests, duplicates),
                "sessionDiagnostics",
                sessions.report(),
                "sessionRedisConnection",
                connection,
                "clock",
                clock);
    }

    private static void addStages(
            Group group,
            QueuedClaimLoadCheck.Sample request,
            long[] t,
            CommitClockEvidence.Bounds clock) {
        if (clock.valid()
                && t[FILTER.ordinal()] != 0
                && t[RESPONSE.ordinal()] != 0
                && request.responseMs() != 0) {
            group.add(
                    "clientSendToServletFilterUpperBound",
                    request.startedMs(),
                    clock.latest(t[FILTER.ordinal()]));
            group.add(
                    "servletCompletionToClientReceiptUpperBound",
                    clock.earliest(t[RESPONSE.ordinal()]),
                    request.responseMs());
        }
        group.add("servletFilterToController", t[FILTER.ordinal()], t[CONTROLLER.ordinal()]);
        group.add("identityAndCampaignMode", t[CONTROLLER.ordinal()], t[MODE_READY.ordinal()]);
        group.add("admissionIncludingPrefetch", t[MODE_READY.ordinal()], t[ADMITTED.ordinal()]);
        group.add("campaignDetail", t[ADMITTED.ordinal()], t[DETAIL_READY.ordinal()]);
        group.add("producerReadiness", t[DETAIL_READY.ordinal()], t[RESERVE_START.ordinal()]);
        group.add("reserve", t[RESERVE_START.ordinal()], t[RESERVED.ordinal()]);
        group.add("brokerAck", t[RESERVED.ordinal()], t[BROKER_ACK.ordinal()]);
        group.add("confirm", t[BROKER_ACK.ordinal()], t[CONFIRMED.ordinal()]);
        group.add("confirmedToServletCompletion", t[CONFIRMED.ordinal()], t[RESPONSE.ordinal()]);
        group.add("durableInboxAdmission", t[INBOX_START.ordinal()], t[INBOX_COMMITTED.ordinal()]);
        group.add(
                "inboxCommittedToServletCompletion",
                t[INBOX_COMMITTED.ordinal()],
                t[RESPONSE.ordinal()]);
        group.add(
                "queueFullLookup", t[QUEUE_FULL_CHECK.ordinal()], t[QUEUE_FULL_CHECKED.ordinal()]);
        group.add(
                "queueFullBorrow",
                t[QUEUE_FULL_BORROW.ordinal()],
                t[QUEUE_FULL_BORROWED.ordinal()]);
        group.add("servletFilterToCompletion", t[FILTER.ordinal()], t[RESPONSE.ordinal()]);
        group.add("clientSendToReceipt", request.startedMs(), request.responseMs());
    }

    private static final class Group {
        int requests, traces, mismatches, clockReversals;
        final Map<String, Integer> statusDifferences = new LinkedHashMap<>();
        final Map<String, List<Long>> durations = new LinkedHashMap<>();

        void add(String name, long from, long to) {
            if (from == 0 || to == 0) return;
            if (to < from) {
                clockReversals++;
                return;
            }
            durations.computeIfAbsent(name, ignored -> new ArrayList<>()).add(to - from);
        }

        Map<String, Object> summary() {
            var stages = new LinkedHashMap<String, Object>();
            durations.forEach(
                    (name, values) -> {
                        values.sort(Long::compare);
                        int n = values.size();
                        stages.put(
                                name,
                                Map.of(
                                        "count",
                                        n,
                                        "p95Ms",
                                        values.get((int) Math.ceil(.95 * n) - 1),
                                        "p99Ms",
                                        values.get((int) Math.ceil(.99 * n) - 1)));
                    });
            return Map.of(
                    "sent",
                    requests,
                    "matchedTraces",
                    traces,
                    "schemaMismatch",
                    mismatches,
                    "serverStatusVsClientOutcome",
                    statusDifferences,
                    "negativeDurations",
                    clockReversals,
                    "stageTimingsMs",
                    stages);
        }
    }
}
