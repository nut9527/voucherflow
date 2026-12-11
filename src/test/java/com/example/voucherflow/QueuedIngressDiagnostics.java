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
import java.util.regex.Pattern;

final class QueuedIngressDiagnostics {
    private static final Pattern ROUTE = Pattern.compile("VF_CLAIM_ROUTE (\\d+) (\\d+) (\\d+) \\[([0-9, ]+)\\]$");

    static Map<String, Object> report(Path log, long campaign, List<QueuedClaimLoadCheck.Sample> requests,
            CommitClockEvidence.Bounds clock) throws IOException {
        try (var lines = Files.lines(log, StandardCharsets.ISO_8859_1)) {
            return report(lines::iterator, campaign, requests, clock);
        }
    }

    static Map<String, Object> report(Iterable<String> lines, long campaign, List<QueuedClaimLoadCheck.Sample> requests,
            CommitClockEvidence.Bounds clock) {
        var byUser = new HashMap<Long, QueuedClaimLoadCheck.Sample>();
        var accepted = new Group();
        var rejected = new Group();
        var slowest = new Group();
        var tail = requests.stream().filter(QueuedClaimLoadCheck.Sample::valid)
                .sorted(Comparator.comparingLong((QueuedClaimLoadCheck.Sample r) ->
                        r.responseMs() - r.startedMs()).reversed())
                .limit((requests.stream().filter(QueuedClaimLoadCheck.Sample::valid).count() + 19) / 20)
                .map(QueuedClaimLoadCheck.Sample::user).collect(java.util.stream.Collectors.toSet());
        slowest.requests = tail.size();
        for (var request : requests) {
            if (request.startedMs() == 0) continue;
            byUser.put(request.user(), request);
            (request.valid() ? accepted : rejected).requests++;
        }
        var matched = new HashSet<Long>();
        int duplicates = 0;
        for (String line : lines) {
            var m = ROUTE.matcher(line);
            if (!m.find() || Long.parseLong(m.group(1)) != campaign) continue;
            var request = byUser.get(Long.parseLong(m.group(2)));
            if (request == null) continue;
            if (!matched.add(request.user())) {
                duplicates++;
                continue;
            }
            var group = request.valid() ? accepted : rejected;
            long[] t = Arrays.stream(m.group(4).split(", ")).mapToLong(Long::parseLong).toArray();
            if (t.length != Stage.values().length && t.length != RESPONSE.ordinal() + 1) {
                group.mismatches++;
                continue;
            }
            int serverStatus = Integer.parseInt(m.group(3));
            if (serverStatus != request.status()) {
                group.statusDifferences.merge(serverStatus + "/" + request.code(), 1, Integer::sum);
            }
            group.traces++;
            var times = Arrays.copyOf(t, Stage.values().length);
            addStages(group, request, times, clock);
            if (tail.contains(request.user())) {
                slowest.traces++;
                addStages(slowest, request, times, clock);
            }
        }
        return Map.of("accepted", accepted.summary(), "notAccepted", rejected.summary(),
                "slowestFivePercentAccepted", slowest.summary(), "duplicateTraces", duplicates,
                "clock", clock);
    }

    private static void addStages(Group group, QueuedClaimLoadCheck.Sample request, long[] t,
            CommitClockEvidence.Bounds clock) {
        if (clock.valid() && t[FILTER.ordinal()] != 0 && t[RESPONSE.ordinal()] != 0 && request.responseMs() != 0) {
            group.add("clientSendToServletFilterUpperBound", request.startedMs(), clock.latest(t[FILTER.ordinal()]));
            group.add("servletCompletionToClientReceiptUpperBound",
                    clock.earliest(t[RESPONSE.ordinal()]), request.responseMs());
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
        group.add("inboxCommittedToServletCompletion", t[INBOX_COMMITTED.ordinal()], t[RESPONSE.ordinal()]);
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
            durations.forEach((name, values) -> {
                values.sort(Long::compare);
                int n = values.size();
                stages.put(name, Map.of("count", n, "p95Ms", values.get((int) Math.ceil(.95 * n) - 1),
                        "p99Ms", values.get((int) Math.ceil(.99 * n) - 1)));
            });
            return Map.of("sent", requests, "matchedTraces", traces, "schemaMismatch", mismatches,
                    "serverStatusVsClientOutcome", statusDifferences,
                    "negativeDurations", clockReversals, "stageTimingsMs", stages);
        }
    }
}
