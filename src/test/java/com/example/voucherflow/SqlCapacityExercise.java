package com.example.voucherflow;

import com.example.voucherflow.ClaimDeliveryEvidence.Latencies;
import com.example.voucherflow.QueuedClaimLoadCheck.Account;
import com.example.voucherflow.QueuedClaimLoadCheck.Coupon;
import com.example.voucherflow.QueuedClaimLoadCheck.Response;
import com.example.voucherflow.queue.ClaimCommand;
import com.example.voucherflow.queue.SqlCapacityFeedback;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.springframework.jdbc.core.JdbcTemplate;

/** Isolated SQL_INBOX exercises. The fixture shares the existing driver's single DB connection. */
final class SqlCapacityExercise {
    private static final int LEAD = 12, PEAK = 16, RECOVERY = 8;
    private static final int STORE_SECONDS = LEAD + PEAK + RECOVERY;
    private static final int HOT_USERS = 600 * PEAK + 120 * RECOVERY;
    private static final int SMALL_USERS = 40 * (PEAK + RECOVERY);
    private static final int SELL_USERS = 100_000;
    private static final int CLIENT_LIMIT = 1024;
    // Match the live wait concurrency used in the 600/s deployment suite. POST arrivals remain
    // open-loop.
    private static final int RESULT_LIMIT = 96;

    private final QueuedClaimLoadCheck driver;
    private final JdbcTemplate db;
    private final CapacityGateway gateway;
    private final QueuedClaimLoadCheck.RoundCalibration calibration;
    private final Map<String, String> peakLookups = new ConcurrentHashMap<>();
    private final String scenario, mode;
    private final boolean soldout;
    private final Map<String, Long> campaigns = new LinkedHashMap<>();
    private final List<String> reasons = new ArrayList<>();
    private final List<Attempt> plan = new ArrayList<>();
    private final List<Map<String, Object>> snapshots = new ArrayList<>();
    private final ConcurrentLinkedQueue<String> errors = new ConcurrentLinkedQueue<>();
    private final Map<String, String> peakReplays = new ConcurrentHashMap<>();
    private final Semaphore claims = new Semaphore(CLIENT_LIMIT);
    private final Semaphore views = new Semaphore(RESULT_LIMIT, true);
    private final Semaphore store = new Semaphore(24, true);
    private List<Coupon> cards;
    private long fixture, start, firstSealMs = -1, rowsAtSeal, rejectsAtSeal;
    private int nextAccount;
    private boolean consistent = true;

    static final class Attempt {
        final String flow;
        final Account account;
        final long offset;
        final int index;
        long sent, received, firstRead, visible;
        long checked, released;
        CapacityTimeline.Hop hop;
        int port;
        int position, rate;
        String outcome = "NOT_SENT";
        boolean accepted, valid;
        long voucher;

        Attempt(String flow, Account account, long offset, int index) {
            this.flow = flow;
            this.account = account;
            this.offset = offset;
            this.index = index;
        }
    }

    static Map<String, Object> run(
            QueuedClaimLoadCheck driver,
            JdbcTemplate db,
            String scenario,
            String mode,
            CapacityGateway gateway)
            throws Exception {
        return new SqlCapacityExercise(driver, db, scenario, mode, gateway).run();
    }

    private SqlCapacityExercise(
            QueuedClaimLoadCheck driver,
            JdbcTemplate db,
            String scenario,
            String mode,
            CapacityGateway gateway) {
        this.driver = driver;
        this.gateway = gateway;
        calibration =
                gateway == null
                        ? null
                        : driver
                        .new RoundCalibration(
                                QueuedClaimLoadCheck.ClientClock.capture(), null, null);
        this.db = db;
        this.scenario = scenario;
        this.mode = mode;
        soldout = scenario.equals("soldout");
        if (!soldout && !scenario.equals("multi"))
            throw new IllegalArgumentException("Unknown SQL scenario");
    }

    private void prepare() throws Exception {
        int count = soldout ? SELL_USERS : 2 * HOT_USERS + SMALL_USERS + STORE_SECONDS * 32;
        driver.users = SqlCapacityAccounts.prepare(db, driver.sessions, count);
        if (soldout) {
            campaigns.put("soldout", driver.publishQueued(1000, true));
            schedule("soldout", 0, 100, 1000, 0);
        } else {
            fixture = driver.campaign(STORE_SECONDS * 10, "DIRECT", false);
            cards = driver.seedCards(fixture, STORE_SECONDS * 10);
            campaigns.put("direct", driver.campaign(STORE_SECONDS * 30, "DIRECT", false));
            campaigns.put("supplier", driver.campaign(STORE_SECONDS * 2, "DIRECT", true));
            schedule("direct", 0, STORE_SECONDS, 30, 0);
            schedule("supplier", 0, STORE_SECONDS, 2, 0);
            schedule("read", 0, STORE_SECONDS, 20, 0);
            schedule("redeem", 0, STORE_SECONDS, 10, 0);
            for (String flow : List.of("hotA", "hotB", "small")) {
                boolean small = flow.equals("small");
                campaigns.put(flow, driver.publishQueued(small ? SMALL_USERS : HOT_USERS, true));
                int peakRate = small ? 40 : 600;
                schedule(flow, LEAD, PEAK, peakRate, 0);
                schedule(flow, LEAD + PEAK, RECOVERY, small ? 40 : 120, PEAK * peakRate);
            }
        }
        plan.sort(Comparator.comparingLong(s -> s.offset));
        if (gateway != null) {
            var groups =
                    plan.stream()
                            .filter(a -> queued(a.flow))
                            .collect(
                                    Collectors.groupingBy(
                                            a -> TimeUnit.NANOSECONDS.toSeconds(a.offset)));
            for (var group : groups.values()) {
                for (int i = 0; i < group.size(); i++) {
                    group.get(i).position = i;
                    group.get(i).rate = group.size();
                }
            }
            gateway.prepare();
        }
        if (nextAccount != count)
            throw new IllegalStateException("Wrong number of distinct fixture accounts");
    }

    private void schedule(String flow, int second, int seconds, int rate, int first) {
        for (int i = 0; i < seconds * rate; i++) {
            int index = first + i;
            var account =
                    switch (flow) {
                        case "read" -> driver.users.get(index % cards.size());
                        case "redeem" -> driver.clerk;
                        default -> driver.users.get(nextAccount++);
                    };
            plan.add(
                    new Attempt(
                            flow,
                            account,
                            second * 1_000_000_000L + i * 1_000_000_000L / rate,
                            index));
        }
    }

    private boolean queued(String flow) {
        return switch (flow) {
            case "hotA", "hotB", "small", "soldout" -> true;
            default -> false;
        };
    }

    private Map<String, Object> run() throws Exception {
        prepare();
        var before = metrics();
        if (gateway != null) calibration.sample(CommitClockEvidence.Phase.BEFORE);
        // The controller timestamps decisions from Redis TIME. Avoid mixing the Windows host and VM
        // clocks.
        long redisStart =
                driver.redis.execute(
                        (org.springframework.data.redis.core.RedisCallback<Long>)
                                connection -> connection.serverCommands().time());
        int seconds = soldout ? 100 : STORE_SECONDS;
        System.out.printf(
                "VF_SQL_CAPACITY start scenario=%s mode=%s requests=%d%n",
                scenario, mode, plan.size());
        try (var sampler = Executors.newSingleThreadScheduledExecutor();
                var results = Executors.newVirtualThreadPerTaskExecutor();
                var requests = Executors.newVirtualThreadPerTaskExecutor()) {
            start = System.nanoTime();
            var sampling =
                    sampler.scheduleWithFixedDelay(
                            () -> {
                                try {
                                    snapshot();
                                    if (gateway != null)
                                        calibration.sample(CommitClockEvidence.Phase.DURING);
                                } catch (RuntimeException failure) {
                                    errors.add("snapshot:" + failure.getClass().getSimpleName());
                                }
                            },
                            0,
                            500,
                            TimeUnit.MILLISECONDS);
            int progress = 0;
            for (var attempt : plan) {
                QueuedClaimLoadCheck.awaitArrival(start + attempt.offset);
                if (attempt.offset >= TimeUnit.SECONDS.toNanos(progress + 5)) {
                    progress += 5;
                    System.out.printf("VF_SQL_CAPACITY plan=%d/%ds%n", progress, seconds);
                }
                requests.execute(() -> execute(attempt, results));
            }
            requests.shutdown();
            if (!requests.awaitTermination(40, TimeUnit.SECONDS)) {
                requests.shutdownNow();
                reasons.add("requests did not finish within 40s of the scheduled end");
            }
            results.shutdown();
            if (!results.awaitTermination(30, TimeUnit.SECONDS)) {
                results.shutdownNow();
                reasons.add("result reads did not finish within 30s");
            }
            sampling.cancel(false);
        }
        snapshot();
        if (gateway != null) calibration.sample(CommitClockEvidence.Phase.AFTER);
        var after = metrics();
        var report = new LinkedHashMap<String, Object>();
        report.put("scenario", scenario);
        report.put("mode", mode);
        report.put("durationSeconds", seconds);
        if (gateway != null) {
            int planned = (int) plan.stream().filter(a -> queued(a.flow)).count();
            var evidence =
                    gateway.evidence(planned, soldout ? 0 : LEAD, soldout ? 100 : PEAK + RECOVERY);
            report.put("gateway", evidence);
            if (!Boolean.TRUE.equals(evidence.get("verified")))
                reasons.add(
                        "gateway verification failed: measured "
                                + evidence.get("measured")
                                + "/"
                                + planned
                                + ", connection errors "
                                + evidence.get("connectionErrors")
                                + ", route or ID errors "
                                + evidence.get("routeOrIdErrors"));
            if (!soldout) {
                long epoch = calibration.clock.millis(start);
                var client = calibration.hostClock.report("client-host", epoch).bounds();
                report.put("clientClock", client);
                report.put("clientStartMs", epoch);
                int recorded = CapacityTimeline.write(gateway.timeline(), plan, start);
                report.put("timedClaims", recorded);
                if (!client.valid() || recorded != (long) evidence.get("measured"))
                    reasons.add("incomplete ingress timeline or invalid client clock");
                report.put("peakLookups", new TreeMap<>(peakLookups));
                if (peakLookups.size() != 3
                        || !peakLookups.values().stream().allMatch("owner"::equals))
                    reasons.add("peak receipt lookup failed");
            }
        }
        report.put("pendingSamples", snapshots);
        var policy = System.getProperty("vf.load.sqlFeedbackPolicy", "legacy");
        var feedback = new ArrayList<tools.jackson.databind.JsonNode>();
        for (String json : driver.redis.opsForList().range(SqlCapacityFeedback.HISTORY, 0, -1)) {
            var decision = driver.json.readTree(json);
            if (decision.path("atMs").asLong() < redisStart) continue;
            if (!policy.equals(decision.path("policy").asString()))
                throw new IllegalStateException(
                        "Deployed feedback policy differs from the requested policy");
            feedback.add(decision);
        }
        if (!mode.equals("off") && feedback.isEmpty())
            reasons.add("missing Redis feedback decisions");
        report.put("feedbackStartMs", redisStart);
        report.put("feedbackPolicy", policy);
        report.put("feedback", feedback);
        if (!soldout) {
            report.put("peakReplays", new TreeMap<>(peakReplays));
            if (peakReplays.size() != 3
                    || !peakReplays.values().stream().allMatch("sameReceipt"::equals))
                reasons.add("receipt replay during overload failed");
        }
        report.put("metricsBefore", before);
        report.put("metricsAfter", after);
        var delta = new TreeMap<String, Double>();
        after.forEach(
                (name, value) -> {
                    if (!name.contains(".feedback."))
                        delta.put(name, value - before.getOrDefault(name, 0d));
                });
        report.put("counterDelta", delta);
        var flows = new TreeMap<String, Object>();
        var grouped = plan.stream().collect(Collectors.groupingBy(a -> a.flow));
        for (var entry : grouped.entrySet()) {
            String flow = entry.getKey();
            var attempts = entry.getValue();
            var data = summary(attempts);
            if (queued(flow)) audit(flow, attempts, data);
            else checkStore(flow, attempts, data);
            flows.put(flow, data);
        }
        if (!soldout) {
            checkStoreAudit(grouped);
            if (gateway != null) checkSupplierCompletion(grouped.get("supplier"), report);
        } else checkSeal(report);
        if (!errors.isEmpty()) reasons.add("transport, measurement or verification errors");
        report.put(
                "errors",
                errors.stream().collect(Collectors.groupingBy(s -> s, Collectors.counting())));
        report.put("flows", flows);
        report.put("consistent", consistent);
        report.put("reasons", reasons);
        report.put("passed", consistent && reasons.isEmpty());
        return report;
    }

    private void execute(Attempt a, ExecutorService results) {
        boolean sql = queued(a.flow);
        var permits = sql ? claims : store;
        try {
            // Never move a missed peak arrival into the recovery window.
            if (sql) {
                a.checked = System.nanoTime();
                if (!permits.tryAcquire()) {
                    errors.add("claim:NOT_SENT");
                    return;
                }
            } else {
                permits.acquire();
            }
            try {
                // Exercise both producers against the same global budget.
                a.port =
                        sql && (soldout || a.index % 20 != 0)
                                ? driver.hotPort()
                                : driver.storePort();
                String path;
                String body;
                Coupon card = null;
                if (a.flow.equals("read") || a.flow.equals("redeem")) {
                    card = cards.get(a.index % cards.size());
                    boolean read = a.flow.equals("read");
                    path = read ? "/api/me/vouchers/" + card.id() : "/api/clerk/redemptions";
                    body =
                            read
                                    ? null
                                    : driver.json.writeValueAsString(Map.of("code", card.code()));
                } else {
                    path = "/api/campaigns/" + campaigns.get(a.flow) + "/claim";
                    body = "";
                }
                a.sent = System.nanoTime();
                var reply =
                        gateway == null
                                ? driver.call(a.port, a.account, path, body, Map.of())
                                : gateway.send(
                                        a.port, a.account, path, body, Map.of(), sql ? a : null);
                a.received = reply.receivedNanos();
                a.outcome = reply.status() + "_" + reply.body().path("code").asString("INVALID");
                var data = reply.body().path("data");
                a.valid =
                        switch (a.flow) {
                            case "direct" -> reply.status() == 201 && data.hasNonNull("voucherId");
                            case "supplier" -> reply.status() == 202 && data.hasNonNull("orderId");
                            case "read" ->
                                    reply.status() == 200 && data.path("id").asLong() == card.id();
                            case "redeem" ->
                                    reply.status() == 200
                                            && data.path("voucherId").asLong() == card.id()
                                            && !data.path("replayed").asBoolean(true);
                            default -> reply.status() == 202 && receipt(a, reply);
                        };
                if (sql && a.valid) {
                    a.accepted = true;
                    String ticket = data.path("ticket").asString();
                    results.execute(() -> readResult(a, ticket));
                    if (!soldout
                            && a.offset >= TimeUnit.SECONDS.toNanos(LEAD + 4)
                            && a.received - start < TimeUnit.SECONDS.toNanos(LEAD + PEAK)
                            && peakReplays.putIfAbsent(a.flow, "pending") == null) {
                        results.execute(() -> replayDuringPeak(a));
                    }
                }
            } finally {
                a.released = System.nanoTime();
                permits.release();
            }
        } catch (Exception ex) {
            a.outcome = "ERROR_" + ex.getClass().getSimpleName();
            errors.add(a.outcome);
        }
    }

    private Response followup(
            int port, Account user, String path, String body, Map<String, String> headers)
            throws Exception {
        return gateway == null
                ? driver.call(port, user, path, body, headers)
                : gateway.send(port, user, path, body, headers, null);
    }

    private void replayDuringPeak(Attempt a) {
        try {
            int other = a.port == driver.hotPort() ? driver.storePort() : driver.hotPort();
            String path = "/api/campaigns/" + campaigns.get(a.flow) + "/claim";
            if (gateway != null) {
                var reply =
                        followup(
                                other,
                                a.account,
                                "/api/me/claims/by-campaign/"
                                        + campaigns.get(a.flow)
                                        + "?includeVoucher=true",
                                null,
                                Map.of());
                var data = reply.body().path("data");
                boolean owner =
                        reply.status() == 200
                                && claimId(a).equals(data.path("claimId").asString(""))
                                && ("QUEUED".equals(data.path("status").asString(""))
                                        || verifiedVoucher(a, reply) > 0)
                                && reply.receivedNanos() - start
                                        < TimeUnit.SECONDS.toNanos(LEAD + PEAK);
                peakLookups.put(a.flow, owner ? "owner" : "missing-or-late");
            }
            for (int i = 0; i < 3; i++) {
                var reply = followup(other, a.account, path, "", Map.of());
                if (!receipt(a, reply)) {
                    peakReplays.put(a.flow, "unexpected-" + reply.status());
                    return;
                }
            }
            peakReplays.put(a.flow, "sameReceipt");
        } catch (Exception failure) {
            peakReplays.put(a.flow, failure.getClass().getSimpleName());
        }
    }

    private String claimId(Attempt a) {
        return ClaimCommand.idFor(campaigns.get(a.flow), a.account.id()).toString();
    }

    private boolean receipt(Attempt a, Response reply) {
        var data = reply.body().path("data");
        return reply.status() == 202
                && reply.body().path("code").asString("").equals("OK")
                && data.hasNonNull("ticket")
                && claimId(a).equals(data.path("claimId").asString(""));
    }

    private void readResult(Attempt a, String ticket) {
        try {
            views.acquire();
            try {
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                a.firstRead = System.nanoTime();
                do {
                    var response =
                            followup(
                                    driver.hotPort(),
                                    a.account,
                                    "/api/me/claims/" + claimId(a) + "/wait?includeVoucher=true",
                                    null,
                                    Map.of("X-Claim-Ticket", ticket));
                    long voucher = verifiedVoucher(a, response);
                    if (voucher >= 0) {
                        a.voucher = voucher;
                        a.visible = response.receivedNanos();
                        return;
                    }
                    if (response.status() != 200) {
                        errors.add("wait:" + response.status());
                        return;
                    }
                    Thread.sleep(60);
                } while (System.nanoTime() < until);
                errors.add("wait:missing-terminal");
            } finally {
                views.release();
            }
        } catch (Exception ex) {
            errors.add("wait:" + ex.getClass().getSimpleName());
        }
    }

    // -1 is an incomplete or invalid response. 0 is an explicitly rejected decision.
    private long verifiedVoucher(Attempt a, Response response) {
        if (response.status() != 200 || !"OK".equals(response.body().path("code").asString("")))
            return -1;
        var data = response.body().path("data");
        if (!claimId(a).equals(data.path("claimId").asString(""))) return -1;
        if ("REJECTED".equals(data.path("status").asString("")))
            return soldout && "OUT_OF_STOCK".equals(data.path("reason").asString("")) ? 0 : -1;
        if (!"FULFILLED".equals(data.path("status").asString(""))) return -1;
        var voucher = data.path("voucher");
        long id = voucher.path("id").asLong(-1);
        if (id <= 0
                || data.path("voucherId").asLong(-1) != id
                || !data.path("orderId").asString("").equals(voucher.path("orderId").asString("-"))
                || voucher.path("campaignId").asLong(-1) != campaigns.get(a.flow)
                || voucher.path("redemptionCode").asString("").isBlank()) return -1;
        return id;
    }

    private Map<String, Object> summary(List<Attempt> attempts) {
        var data = new LinkedHashMap<String, Object>();
        data.put("planned", attempts.size());
        data.put("sent", attempts.stream().filter(a -> a.sent != 0).count());
        data.put("storeEntry", attempts.stream().filter(a -> a.port == driver.storePort()).count());
        data.put(
                "outcomes",
                attempts.stream()
                        .collect(Collectors.groupingBy(a -> a.outcome, Collectors.counting())));
        data.put("valid", attempts.stream().filter(a -> a.valid).count());
        data.put("dispatchMs", latency(attempts, a -> a.sent, true));
        data.put("responseMs", latency(attempts, a -> a.received, true));
        data.put("requestMs", latency(attempts, a -> a.received, false));
        data.put(
                "successfulMs",
                latency(attempts.stream().filter(a -> a.valid).toList(), a -> a.received, true));
        if (queued(attempts.getFirst().flow)) {
            var sentBySecond =
                    attempts.stream()
                            .filter(a -> a.sent != 0)
                            .collect(
                                    Collectors.groupingBy(
                                            a ->
                                                    (int)
                                                            TimeUnit.NANOSECONDS.toSeconds(
                                                                    a.sent - start),
                                            TreeMap::new,
                                            Collectors.counting()));
            data.put("sentBySecond", sentBySecond);
            int peakEnd = soldout ? 100 : LEAD + PEAK;
            long planned =
                    attempts.stream()
                            .filter(a -> a.offset < TimeUnit.SECONDS.toNanos(peakEnd))
                            .count();
            long sent =
                    sentBySecond.headMap(peakEnd).values().stream()
                            .mapToLong(Long::longValue)
                            .sum();
            data.put("plannedInPeak", planned);
            data.put("sentInPeak", sent);
            if (sent * 100 < planned * 99)
                reasons.add(attempts.getFirst().flow + ": <99% dispatched within peak");
            data.put(
                    "firstReadDelayMs",
                    Latencies.of(
                            attempts.stream()
                                    .filter(a -> a.firstRead != 0)
                                    .map(a -> Math.ceilDiv(a.firstRead - a.received, 1_000_000L))
                                    .collect(Collectors.toCollection(ArrayList::new))));
            data.put(
                    "voucherWithinTwoSeconds",
                    attempts.stream()
                            .filter(
                                    a ->
                                            a.voucher > 0
                                                    && a.visible - start - a.offset
                                                            <= TimeUnit.SECONDS.toNanos(2))
                            .count());
            data.put("verifiedTerminalsMs", latency(attempts, a -> a.visible, true));
            data.put(
                    "voucherMs",
                    latency(
                            attempts.stream().filter(a -> a.voucher > 0).toList(),
                            a -> a.visible,
                            true));
            data.put(
                    "byPhase",
                    attempts.stream()
                            .collect(
                                    Collectors.groupingBy(
                                            a ->
                                                    soldout
                                                            ? "all"
                                                            : a.offset
                                                                            < TimeUnit.SECONDS
                                                                                    .toNanos(
                                                                                            LEAD
                                                                                                    + PEAK)
                                                                    ? "peak"
                                                                    : "recovery",
                                            Collectors.groupingBy(
                                                    a -> a.outcome, Collectors.counting()))));
            data.put(
                    "acceptedBySendSecond",
                    attempts.stream()
                            .filter(a -> a.accepted)
                            .collect(
                                    Collectors.groupingBy(
                                            a ->
                                                    (int)
                                                            TimeUnit.NANOSECONDS.toSeconds(
                                                                    a.sent - start),
                                            TreeMap::new,
                                            Collectors.counting())));
        }
        return data;
    }

    private Latencies latency(
            List<Attempt> attempts,
            java.util.function.ToLongFunction<Attempt> until,
            boolean planned) {
        var values = new ArrayList<Long>();
        for (var a : attempts) {
            long end = until.applyAsLong(a);
            if (end != 0)
                values.add(Math.ceilDiv(end - (planned ? start + a.offset : a.sent), 1_000_000L));
        }
        return Latencies.of(values);
    }

    private void audit(String flow, List<Attempt> attempts, Map<String, Object> report) {
        long id = campaigns.get(flow);
        var accepted = attempts.stream().filter(a -> a.accepted).toList();
        var attemptsByUser = new HashMap<Long, Attempt>();
        attempts.forEach(a -> attemptsByUser.put(a.account.id(), a));
        long[] counts = new long[5];
        var decisionMs = new ArrayList<Long>();
        db.query(
                """
                SELECT i.user_id,i.claim_id,i.status,r.claim_id,r.rejection,v.id,
                       TIMESTAMPDIFF(MICROSECOND,i.accepted_at,r.decided_at)
                FROM claim_inbox i
                LEFT JOIN claim_results r ON r.campaign_id=i.campaign_id AND r.user_id=i.user_id
                LEFT JOIN user_vouchers v ON v.order_id=r.order_id AND v.user_id=i.user_id AND v.campaign_id=i.campaign_id
                WHERE i.campaign_id=?
                """,
                rs -> {
                    counts[0]++;
                    var a = attemptsByUser.get(rs.getLong(1));
                    if (a == null
                            || !"DONE".equals(rs.getString(3))
                            || !claimId(a).equals(rs.getString(2))
                            || !claimId(a).equals(rs.getString(4))) {
                        counts[1]++;
                        return;
                    }
                    long voucher = rs.getLong(6);
                    if (voucher == 0 && (!soldout || !"OUT_OF_STOCK".equals(rs.getString(5))))
                        counts[1]++;
                    if (a.visible != 0 && voucher != a.voucher) counts[1]++;
                    if (a.accepted) counts[2]++;
                    else counts[3]++;
                    if (voucher > 0) counts[4]++;
                    decisionMs.add(Math.ceilDiv(rs.getLong(7), 1000L));
                },
                id);
        var stats = driver.accounting.inspect(id);
        long results = count("SELECT COUNT(*) FROM claim_results WHERE campaign_id=?", id);
        long occupied =
                count(
                        "SELECT COUNT(*) FROM claim_inbox_slots WHERE campaign_id=? AND occupied=1",
                        id);
        long distinct =
                count("SELECT COUNT(DISTINCT user_id) FROM user_vouchers WHERE campaign_id=?", id);
        report.put("accepted", accepted.size());
        report.put("inboxRows", counts[0]);
        report.put("brokenLinks", counts[1]);
        report.put("unconfirmedPersisted", counts[3]);
        report.put("issued", counts[4]);
        report.put("rejectionsWritten", results - counts[4]);
        report.put("decisions", results);
        report.put("distinctOwners", distinct);
        report.put("occupied", occupied);
        report.put("accounting", stats);
        report.put("acceptedToDecisionMs", Latencies.of(decisionMs));
        if (counts[1] != 0
                || counts[2] != accepted.size()
                || counts[0] != results
                || occupied != 0
                || !stats.consistent()
                || stats.voucherCount() != counts[4]
                || distinct != counts[4]
                || stats.issuedStock() != counts[4]
                || (soldout && counts[4] != 1000)) {
            consistent = false;
            reasons.add(flow + ": SQL ownership, stock, receipt or decision mismatch");
        }
        if (accepted.isEmpty() || accepted.stream().anyMatch(a -> a.visible == 0))
            reasons.add(flow + ": missing verified terminal");
        if (counts[3] != 0
                || attempts.stream()
                        .anyMatch(
                                a ->
                                        !a.accepted
                                                && !a.outcome.equals("429_RATE_LIMITED")
                                                && !(soldout
                                                        && a.outcome.equals("409_OUT_OF_STOCK"))))
            reasons.add(flow + ": unconfirmed or unexpected response");
        if (!soldout) {
            for (int second = LEAD; second < STORE_SECONDS; second++) {
                long s = second;
                if (accepted.stream()
                        .noneMatch(a -> TimeUnit.NANOSECONDS.toSeconds(a.sent - start) == s)) {
                    reasons.add(flow + ": no accepted request from second " + second);
                    break;
                }
            }
        }
        replay(flow, accepted, report);
    }

    private void replay(String flow, List<Attempt> accepted, Map<String, Object> report) {
        long campaign = campaigns.get(flow);
        int posts = 0, found = 0;
        int size = Math.min(8, accepted.size());
        for (int i = 0; i < size; i++) {
            var a = accepted.get(i * accepted.size() / size);
            try {
                // Deliberately use no ticket and a different API for recovery.
                int other = a.port == driver.hotPort() ? driver.storePort() : driver.hotPort();
                var recovered =
                        followup(
                                other,
                                a.account,
                                "/api/me/claims/by-campaign/" + campaign + "?includeVoucher=true",
                                null,
                                Map.of());
                if (a.visible != 0 && verifiedVoucher(a, recovered) == a.voucher) found++;
                for (int repeat = 0; repeat < 3; repeat++) {
                    var reply =
                            followup(
                                    other,
                                    a.account,
                                    "/api/campaigns/" + campaign + "/claim",
                                    "",
                                    Map.of());
                    if (receipt(a, reply)) posts++;
                }
            } catch (Exception ex) {
                errors.add("replay:" + ex.getClass().getSimpleName());
            }
        }
        report.put(
                "recovery",
                Map.of(
                        "withoutTicket",
                        size,
                        "verified",
                        found,
                        "repeatPosts",
                        size * 3,
                        "sameReceipt",
                        posts));
        if (found != size || posts != size * 3) reasons.add(flow + ": receipt recovery failed");
        if (count("SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=?", campaign)
                        != (long) report.get("inboxRows")
                || count("SELECT COUNT(*) FROM user_vouchers WHERE campaign_id=?", campaign)
                        != (long) report.get("issued")) {
            consistent = false;
            reasons.add(flow + ": repeat created new records");
        }
    }

    private void snapshot() {
        var row = new LinkedHashMap<String, Object>();
        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        row.put("atMs", elapsed);
        row.put(
                "recommendedRate",
                driver.redis
                        .opsForValue()
                        .get(com.example.voucherflow.protection.SqlAdmissionBudget.RATE));
        row.put("claimConcurrency", CLIENT_LIMIT - claims.availablePermits());
        row.put("resultConcurrency", RESULT_LIMIT - views.availablePermits());
        campaigns.forEach(
                (name, id) -> {
                    if (!queued(name)) return;
                    row.put(
                            name,
                            db.queryForObject(
                                    """
                    SELECT COUNT(*),COALESCE(TIMESTAMPDIFF(MICROSECOND,MIN(accepted_at),UTC_TIMESTAMP(3)),0)
                    FROM claim_inbox WHERE campaign_id=? AND status='PENDING'
                    """,
                                    (rs, n) ->
                                            Map.of(
                                                    "pending",
                                                    rs.getLong(1),
                                                    "oldestMs",
                                                    rs.getLong(2) / 1000),
                                    id));
                });
        snapshots.add(row);
        if (soldout && firstSealMs < 0) {
            long id = campaigns.get("soldout");
            if (count("SELECT COUNT(*) FROM claim_inbox_sellouts WHERE campaign_id=?", id) > 0) {
                rowsAtSeal = count("SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=?", id);
                rejectsAtSeal = rejected(id);
                firstSealMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            }
        }
    }

    private void checkSeal(Map<String, Object> report) {
        long id = campaigns.get("soldout");
        long after =
                count(
                        """
                SELECT COUNT(*) FROM claim_inbox i JOIN claim_inbox_sellouts s ON s.campaign_id=i.campaign_id
                WHERE i.campaign_id=? AND i.accepted_at>s.confirmed_at
                """,
                        id);
        long late = count("SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=?", id) - rowsAtSeal;
        report.put(
                "seal",
                Map.of(
                        "firstObservedMs",
                        firstSealMs,
                        "inboxAtObservation",
                        rowsAtSeal,
                        "rejectedAtObservation",
                        rejectsAtSeal,
                        "additionalInbox",
                        late,
                        "additionalRejectedDecisions",
                        rejected(id) - rejectsAtSeal,
                        "acceptedTimestampAfterConfirmation",
                        after));
        if (firstSealMs < 0
                || after != 0
                || late != 0
                || plan.stream().noneMatch(a -> "409_OUT_OF_STOCK".equals(a.outcome)))
            reasons.add("missing sellout protection or new admission after confirmed sellout");
    }

    private long rejected(long id) {
        return count(
                "SELECT COUNT(*) FROM claim_results WHERE campaign_id=? AND rejection IS NOT NULL",
                id);
    }

    private long count(String sql, long id) {
        return db.queryForObject(sql, Long.class, id);
    }

    private void checkStore(String flow, List<Attempt> attempts, Map<String, Object> report) {
        if (attempts.stream().anyMatch(a -> !a.valid))
            reasons.add(flow + ": store requests failed");
        long limit =
                switch (flow) {
                    case "direct" -> 500;
                    case "read" -> 200;
                    case "redeem" -> 300;
                    default -> 2000;
                };
        Latencies successful = (Latencies) report.get("successfulMs");
        if (successful.p95Ms() == null || successful.p95Ms() > limit)
            reasons.add(flow + ": request P95 above budget");
    }

    private void checkStoreAudit(Map<String, List<Attempt>> grouped) throws InterruptedException {
        for (String flow : List.of("supplier", "direct", "redeem")) {
            long id = flow.equals("redeem") ? fixture : campaigns.get(flow);
            long valid = grouped.get(flow).stream().filter(a -> a.valid).count();
            var stats = driver.accounting.inspect(id);
            if (flow.equals("supplier")) {
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (stats.pendingCount() > 0 && System.nanoTime() < until) {
                    Thread.sleep(200);
                    stats = driver.accounting.inspect(id);
                }
            }
            if (!stats.consistent()
                    || (flow.equals("redeem") ? stats.redemptionCount() : stats.voucherCount())
                            != valid) {
                consistent = false;
                reasons.add(flow + ": store accounting mismatch");
            }
        }
    }

    private void checkSupplierCompletion(List<Attempt> attempts, Map<String, Object> report) {
        var bounds =
                calibration
                        .redisClock
                        .report("docker-redis-time", calibration.clock.millis(start))
                        .bounds();
        report.put("databaseClock", bounds);
        var completed = new HashMap<Long, Long>();
        db.query(
                """
                SELECT o.user_id,CAST(UNIX_TIMESTAMP(o.completed_at)*1000 AS SIGNED)
                FROM fulfillment_orders o JOIN user_vouchers v
                  ON v.order_id=o.id AND v.user_id=o.user_id AND v.campaign_id=o.campaign_id
                WHERE o.campaign_id=? AND o.status='FULFILLED'
                """,
                rs -> {
                    completed.put(rs.getLong(1), rs.getLong(2));
                },
                campaigns.get("supplier"));
        var timings = new ArrayList<Long>();
        for (var a : attempts) {
            Long done = completed.get(a.account.id());
            if (bounds.valid() && a.valid && done != null) {
                long ms = bounds.latest(done) - calibration.clock.millis(start + a.offset);
                if (ms >= 0) timings.add(ms);
            }
        }
        var latency = Latencies.of(timings);
        report.put("supplierToVoucherMs", latency);
        if (timings.size() != attempts.size() || latency.p95Ms() == null || latency.p95Ms() > 2000)
            reasons.add("supplier: missing voucher, invalid clock or P95 above budget");
    }

    private Map<String, Double> metrics() throws Exception {
        var values = new TreeMap<String, Double>();
        for (int port : List.of(driver.storePort(), driver.hotPort())) {
            String role = port == driver.storePort() ? "store" : "hot";
            if (role.equals("hot") && mode.equals("enforce")) {
                metric(values, role, port, "vf.claim.ingress.saturated");
                metric(values, role, port, "vf.claim.ingress.early");
                metric(values, role, port, "vf.claim.ingress.severe");
            }
            for (String reason : List.of("overloaded", "timeouts", "joined")) {
                metric(values, role, port, "vf.claim.inbox.admission.lookup." + reason);
            }
            for (String reason : List.of("share", "borrow", "global", "campaign", "unavailable")) {
                metric(values, role, port, "vf.claim.sql.admission?tag=reason:" + reason);
            }
            if (soldout) {
                for (String name : List.of("rejected", "replayed", "snapshots", "fallback"))
                    metric(values, role, port, "vf.claim.inbox.sellout." + name);
            }
        }
        for (String name : List.of("contended", "wait.granted"))
            metric(values, "store", driver.storePort(), "vf.claim.direct." + name);
        for (String name :
                List.of(
                        "recommended.rate",
                        "commit.rate",
                        "pending",
                        "oldest.millis",
                        "connection.waiters",
                        "connection.millis",
                        "store.errors"))
            metric(values, "store", driver.storePort(), "vf.claim.sql.feedback." + name);
        return values;
    }

    private void metric(Map<String, Double> values, String role, int port, String metric)
            throws Exception {
        var reply = driver.call(port, driver.admin, "/actuator/metrics/" + metric, null, Map.of());
        if (reply.status() == 200) {
            double value =
                    reply.body().path("measurements").path(0).path("value").asDouble(Double.NaN);
            if (Double.isFinite(value)) values.put(role + "." + metric, value);
        }
    }
}
