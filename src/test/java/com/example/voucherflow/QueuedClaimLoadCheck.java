package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.campaign.mapper.CampaignMapper;
import com.example.voucherflow.fulfillment.FulfillmentProperties;
import com.example.voucherflow.fulfillment.supplier.SupplierProtocol;
import com.example.voucherflow.identity.LoginPrincipal;
import com.example.voucherflow.identity.model.Role;
import com.example.voucherflow.infrastructure.RocketMqRuntime;
import com.example.voucherflow.issuance.ClaimService;
import com.example.voucherflow.reconciliation.LocalReconciliationService;
import com.example.voucherflow.support.IsolatedRocketMq;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.context.HttpSessionSecurityContextRepository;
import org.springframework.session.Session;
import org.springframework.session.SessionRepository;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.*;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Testcontainers
class QueuedClaimLoadCheck extends MySqlIntegrationTest {
    @Container
    static final GenericContainer<?> REDIS =
            new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);

    static final IsolatedRocketMq MQ = new IsolatedRocketMq();
    static final String WORKER_JAR = System.getProperty("vf.load.workerJar");
    static final String TICKET_KEY = "bench-only-ticket-key-32-bytes-or-longer";

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry p) {
        MQ.start();
        p.add("voucherflow.messaging.endpoints", MQ::endpoint);
        p.add("voucherflow.messaging.enabled", () -> true);
        p.add("voucherflow.messaging.consumer-enabled", () -> WORKER_JAR == null);
        p.add(
                "voucherflow.session-store",
                () ->
                        System.getProperty(
                                "vf.load.sessionStore", WORKER_JAR == null ? "jdbc" : "redis"));
        p.add("voucherflow.messaging.ticket-secret", () -> TICKET_KEY);
        p.add("spring.data.redis.host", REDIS::getHost);
        p.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        p.add("voucherflow.rate-limit.enabled", () -> true);
        p.add("voucherflow.rate-limit.campaign-limit", () -> 1000);
        p.add("voucherflow.cache.enabled", () -> true);
        p.add("voucherflow.fulfillment.enabled", () -> true);
        p.add("voucherflow.fulfillment.api-token", () -> "bench-only-supplier-token-32-bytes");
        p.add("voucherflow.fulfillment.callback-secret", () -> "bench-only-callback-key-32-bytes");
    }

    @AfterAll
    static void closeBroker(@Autowired RocketMqRuntime runtime) throws Exception {
        runtime.close();
        MQ.close();
    }

    @Autowired SessionRepository<?> sessions;
    @Autowired org.testcontainers.mysql.MySQLContainer database;
    @Autowired ObjectMapper json;
    @Autowired io.micrometer.core.instrument.MeterRegistry metrics;
    @Autowired StringRedisTemplate redis;
    @Autowired CampaignMapper campaigns;
    @Autowired ClaimService claims;
    @Autowired TransactionTemplate tx;
    @Autowired LocalReconciliationService accounting;
    @Autowired FulfillmentProperties supplier;
    final HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();

    record Account(long id, String cookie, String csrf) {}

    record Coupon(long id, String code) {}

    record Event(String type, int index, long offset) {}

    record Response(int status, JsonNode body) {}

    record Sample(
            Event event,
            long user,
            long plannedMs,
            long startedMs,
            long responseMs,
            int status,
            boolean valid,
            String code,
            String resourceId,
            String claimId,
            String ticket) {}

    record Decision(
            long user,
            String rejection,
            String order,
            String voucher,
            long completedMs,
            long decidedMs) {}

    final int burstRate = Integer.getInteger("vf.load.burstRate", 200);
    final int burstSeconds = Integer.getInteger("vf.load.burstSeconds", 10);
    final int mixedSeconds = Integer.getInteger("vf.load.mixedSeconds", 60);
    final int drainSeconds = Integer.getInteger("vf.load.drainSeconds", 40);
    final Map<String, SupplierProtocol.Result> remote = new ConcurrentHashMap<>();
    List<Account> users;
    Account clerk;

    @Test
    void measure() throws Exception {
        var scenarios =
                List.of(System.getProperty("vf.load.scenarios", "burst,soldout,mixed").split(","));
        assertThat(scenarios).allMatch(Set.of("burst", "soldout", "mixed")::contains);
        int rounds = Integer.getInteger("vf.load.rounds", 3);
        int count =
                Math.max(
                        burstRate * burstSeconds,
                        scenarios.contains("mixed") ? 30 * mixedSeconds : 1);
        users = accounts(count);
        clerk = account(clerkId(), "queue-clerk", Role.CLERK, sessions);
        var server = startSupplier();
        var reports = new ArrayList<Map<String, Object>>();
        Path root = Path.of("").toAbsolutePath().normalize();
        Path report =
                root.resolve(System.getProperty("vf.load.output", "target/queued-claim-load.json"))
                        .normalize();
        if (!report.startsWith(root))
            throw new IllegalArgumentException("Report must be inside the project");
        Files.createDirectories(report.getParent());
        Process worker = null;
        try {
            if (WORKER_JAR != null)
                worker = startWorker(report.resolveSibling("queued-worker.log"));
            warmup();
            for (String scenario : scenarios) {
                for (int i = 0; i < rounds; i++) {
                    var result = round(scenario, i + 1);
                    reports.add(result);
                    Files.writeString(
                            report,
                            json.writerWithDefaultPrettyPrinter().writeValueAsString(reports));
                    System.out.printf(
                            "%s %d: %s accepted, %s issued, targetMet=%s%n",
                            scenario,
                            i + 1,
                            result.get("accepted"),
                            result.get("issued"),
                            result.get("targetMet"));
                }
            }
        } finally {
            if (worker != null) {
                worker.destroy();
                if (!worker.waitFor(15, TimeUnit.SECONDS)) worker.destroyForcibly().waitFor();
            }
            server.stop(0);
            http.close();
        }
        assertThat(reports).allMatch(r -> Boolean.TRUE.equals(r.get("consistent")));
        if (Boolean.getBoolean("vf.load.strict")) {
            assertThat(reports).allMatch(r -> Boolean.TRUE.equals(r.get("targetMet")));
        }
    }

    private Process startWorker(Path log) throws Exception {
        Path root = Path.of("").toAbsolutePath();
        var builder =
                new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-Duser.home=" + root.resolve(".local/java-user"),
                        "-Djava.io.tmpdir=" + root.resolve(".local/tmp"),
                        "-jar",
                        Path.of(WORKER_JAR).toAbsolutePath().toString(),
                        "--server.port=0",
                        "--spring.datasource.hikari.maximum-pool-size=6",
                        "--spring.datasource.url=" + database.getJdbcUrl(),
                        "--spring.datasource.username=" + database.getUsername(),
                        "--spring.datasource.password=" + database.getPassword(),
                        "--spring.data.redis.host=" + REDIS.getHost(),
                        "--spring.data.redis.port=" + REDIS.getMappedPort(6379),
                        "--voucherflow.messaging.enabled=true",
                        "--voucherflow.messaging.endpoints=" + MQ.endpoint(),
                        "--voucherflow.messaging.ticket-secret=" + TICKET_KEY,
                        "--voucherflow.fulfillment.worker-enabled=false");
        builder.environment().keySet().removeIf(name -> name.startsWith("VF_"));
        return builder.redirectErrorStream(true).redirectOutput(log.toFile()).start();
    }

    private void warmup() throws Exception {
        int size = Math.min(200, users.size());
        long campaign = campaign(size, "QUEUED", false);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            long start = System.nanoTime();
            var receipts = new ArrayList<Future<Sample>>();
            for (int i = 0; i < size; i++) {
                long due = start + i * 25_000_000L;
                while (System.nanoTime() < due) LockSupport.parkNanos(due - System.nanoTime());
                var event = new Event("queued", i, 0);
                receipts.add(
                        pool.submit(
                                () ->
                                        execute(
                                                event,
                                                System.currentTimeMillis(),
                                                campaign,
                                                0,
                                                0,
                                                List.of())));
            }
            for (var receipt : receipts) assertThat(receipt.get().valid).isTrue();
        }
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (count("SELECT COUNT(*) FROM user_vouchers WHERE campaign_id=?", campaign) < size) {
            if (System.nanoTime() >= end)
                throw new AssertionError("Claim worker did not drain warmup");
            Thread.sleep(100);
        }
    }

    private Map<String, Object> round(String scenario, int round) throws Exception {
        boolean mixed = scenario.equals("mixed");
        boolean soldout = scenario.equals("soldout");
        int hotCount = burstRate * burstSeconds / (soldout ? 2 : 1);
        int hotStock = soldout ? Math.max(1, hotCount / 10) : hotCount;
        long hot = campaign(hotStock, "QUEUED", false);
        long direct = mixed ? campaign(30 * mixedSeconds, "DIRECT", false) : 0;
        long supplierCampaign = mixed ? campaign(2 * mixedSeconds, "DIRECT", true) : 0;
        long fixture = mixed ? campaign(10 * mixedSeconds, "DIRECT", false) : 0;
        List<Coupon> cards = mixed ? seedCards(fixture, 10 * mixedSeconds) : List.of();
        List<Event> plan = new ArrayList<>();
        int surgeStart = mixed ? Math.min(20, Math.max(0, mixedSeconds - burstSeconds)) : 0;
        add(plan, "queued", burstRate, hotCount, surgeStart);
        if (mixed) {
            add(plan, "direct", 30, 30 * mixedSeconds, 0);
            add(plan, "read", 20, 20 * mixedSeconds, 0);
            add(plan, "redeem", 10, 10 * mixedSeconds, 0);
            add(plan, "supplier", 2, 2 * mixedSeconds, 0);
        }
        plan.sort(Comparator.comparingLong(Event::offset));
        var samples = new ArrayList<Sample>();
        var slots = new Semaphore(Integer.getInteger("vf.load.inflight", 256));
        var oldestAge = new AtomicLong();
        var peakPending = new AtomicLong();
        int remoteBefore = remote.size();
        try (var monitor = Executors.newSingleThreadScheduledExecutor()) {
            var monitoring =
                    monitor.scheduleAtFixedRate(
                            () -> {
                                String key = "vf:{claim-queue}:accepted";
                                var oldest = redis.opsForZSet().rangeWithScores(key, 0, 0);
                                if (oldest != null && !oldest.isEmpty()) {
                                    long timestamp =
                                            oldest.iterator().next().getScore().longValue();
                                    oldestAge.accumulateAndGet(
                                            System.currentTimeMillis() - timestamp, Math::max);
                                }
                                peakPending.accumulateAndGet(
                                        redis.opsForZSet().zCard(key), Math::max);
                            },
                            0,
                            250,
                            TimeUnit.MILLISECONDS);
            long startNs = System.nanoTime(), startMs = System.currentTimeMillis();
            var brokerAck = metrics.timer("vf.claim.queue.broker.ack.time");
            long initialAckCount = brokerAck.count();
            double initialAckMs = brokerAck.totalTime(TimeUnit.MILLISECONDS);
            long burstEndMs = startMs + surgeStart * 1000L + hotCount * 1000L / burstRate;
            try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
                var futures = new ArrayList<Future<Sample>>();
                for (Event e : plan) {
                    long due = startNs + e.offset;
                    while (System.nanoTime() < due) LockSupport.parkNanos(due - System.nanoTime());
                    long planned = startMs + e.offset / 1_000_000;
                    if (!slots.tryAcquire()) {
                        samples.add(
                                new Sample(
                                        e,
                                        0,
                                        planned,
                                        0,
                                        0,
                                        0,
                                        false,
                                        "NOT_SENT",
                                        null,
                                        null,
                                        null));
                        continue;
                    }
                    futures.add(
                            pool.submit(
                                    () -> {
                                        try {
                                            return execute(
                                                    e,
                                                    planned,
                                                    hot,
                                                    direct,
                                                    supplierCampaign,
                                                    cards);
                                        } finally {
                                            slots.release();
                                        }
                                    }));
                }
                for (var f : futures) samples.add(f.get());
            }

            // 核对所有计划用户。HTTP 回执丢失的指令也可能已经落库。
            long deadline =
                    Math.max(burstEndMs, startMs + (mixed ? mixedSeconds * 1000L : 0))
                            + drainSeconds * 1000L;
            int accepted =
                    (int)
                            samples.stream()
                                    .filter(s -> s.event.type.equals("queued") && s.valid)
                                    .count();
            var submittedUsers =
                    samples.stream()
                            .filter(
                                    s ->
                                            s.event.type.equals("queued")
                                                    && !s.code.equals("NOT_SENT")
                                                    && s.status != 429)
                            .map(Sample::user)
                            .collect(java.util.stream.Collectors.toSet());
            while (System.currentTimeMillis() < deadline) {
                if (count("SELECT COUNT(*) FROM claim_results WHERE campaign_id=?", hot)
                                >= submittedUsers.size()
                        && (!mixed
                                || count(
                                                "SELECT COUNT(*) FROM fulfillment_orders WHERE campaign_id=? AND status IN ('PENDING','UNKNOWN')",
                                                supplierCampaign)
                                        == 0)) break;
                Thread.sleep(150);
            }
            List<Decision> decisions =
                    jdbc.query(
                            """
                SELECT r.user_id,r.rejection,r.order_id,v.id,
                       CAST(UNIX_TIMESTAMP(o.completed_at)*1000 AS SIGNED),
                       CAST(UNIX_TIMESTAMP(r.decided_at)*1000 AS SIGNED)
                FROM claim_results r LEFT JOIN fulfillment_orders o ON o.id=r.order_id
                LEFT JOIN user_vouchers v ON v.order_id=o.id WHERE r.campaign_id=?
                """,
                            (rs, i) ->
                                    new Decision(
                                            rs.getLong(1),
                                            rs.getString(2),
                                            rs.getString(3),
                                            rs.getString(4),
                                            rs.getLong(5),
                                            rs.getLong(6)),
                            hot);
            Map<Long, Decision> byUser = new HashMap<>();
            decisions.forEach(d -> byUser.put(d.user, d));
            var hotSamples = samples.stream().filter(s -> s.event.type.equals("queued")).toList();
            long issued = decisions.stream().filter(d -> d.voucher != null).count();
            long rejected =
                    decisions.stream().filter(d -> "OUT_OF_STOCK".equals(d.rejection)).count();
            long lastDecision = decisions.stream().mapToLong(Decision::decidedMs).max().orElse(0);
            var terminalMs = new ArrayList<Long>();
            for (Sample s : hotSamples) {
                Decision d = byUser.get(s.user);
                if (d != null && d.voucher != null)
                    terminalMs.add(Math.max(0, d.completedMs - s.plannedMs));
            }
            long queryMismatch = verifyTickets(hotSamples, byUser);
            long uniqueReceipts =
                    hotSamples.stream()
                            .filter(Sample::valid)
                            .map(Sample::claimId)
                            .distinct()
                            .count();
            long missingAccepted =
                    hotSamples.stream().filter(s -> s.valid && !byUser.containsKey(s.user)).count();
            long unresolved = submittedUsers.stream().filter(id -> !byUser.containsKey(id)).count();
            var stats = accounting.inspect(hot);
            boolean consistent =
                    stats.consistent()
                            && issued <= hotStock
                            && queryMismatch == 0
                            && accepted > 0
                            && uniqueReceipts == accepted
                            && missingAccepted == 0
                            && unresolved == 0
                            && decisions.size() == issued + rejected
                            && (!soldout ? rejected == 0 : rejected == 0 || issued == hotStock)
                            && stats.voucherCount() == issued
                            && stats.reserveCount() == issued
                            && stats.confirmCount() == issued;

            var report = new LinkedHashMap<String, Object>();
            report.put("scenario", scenario);
            report.put("worker", WORKER_JAR == null ? "embedded" : "separate-jvm");
            report.put(
                    "sessionStore",
                    System.getProperty(
                            "vf.load.sessionStore", WORKER_JAR == null ? "jdbc" : "redis"));
            report.put(
                    "meanBrokerAckMs",
                    (brokerAck.totalTime(TimeUnit.MILLISECONDS) - initialAckMs)
                            / Math.max(1, brokerAck.count() - initialAckCount));
            report.put("round", round);
            report.put("burstRate", burstRate);
            report.put("hotStock", hotStock);
            report.put("plannedHot", hotCount);
            report.put("mixedSeconds", mixed ? mixedSeconds : 0);
            report.put("accepted", accepted);
            report.put("decisions", decisions.size());
            report.put(
                    "peakDecisionsCommittedPerSecond",
                    decisions.stream()
                            .collect(
                                    java.util.stream.Collectors.groupingBy(
                                            d -> d.decidedMs / 1000,
                                            java.util.stream.Collectors.counting()))
                            .values()
                            .stream()
                            .mapToLong(Long::longValue)
                            .max()
                            .orElse(0));
            report.put("issued", issued);
            report.put("soldOut", rejected);
            report.put("pendingOrUnknown", unresolved);
            report.put(
                    "decidedWithoutReceipt",
                    hotSamples.stream()
                            .filter(s -> !s.valid && byUser.containsKey(s.user))
                            .count());
            report.put("missingAccepted", missingAccepted);
            report.put("queryMismatch", queryMismatch);
            report.put("requestToVoucherP95Ms", p95(terminalMs));
            report.put(
                    "drainMs",
                    unresolved == 0 && missingAccepted == 0
                            ? Math.max(0, lastDecision - burstEndMs)
                            : null);
            report.put(
                    "issuedPerSecondIncludingDrain",
                    issued * 1000.0 / Math.max(1, lastDecision - (startMs + 1000L * surgeStart)));
            var byFlow = new LinkedHashMap<String, Object>();
            boolean goals =
                    issued == hotStock
                            && accepted == hotCount
                            && lastDecision <= burstEndMs + drainSeconds * 1000L
                            && (!soldout || rejected == hotCount - hotStock);
            for (String type : plan.stream().map(Event::type).distinct().toList()) {
                var group = samples.stream().filter(s -> s.event.type.equals(type)).toList();
                var histogram = new TreeMap<String, Long>();
                for (Sample s : group) histogram.merge(s.valid ? "OK" : s.code, 1L, Long::sum);
                var good = group.stream().filter(Sample::valid).toList();
                long latency = p95(good.stream().map(s -> s.responseMs - s.plannedMs).toList());
                byFlow.put(
                        type,
                        Map.of(
                                "planned",
                                group.size(),
                                "valid",
                                good.size(),
                                "outcomes",
                                histogram,
                                "dispatchP95Ms",
                                p95(good.stream().map(s -> s.startedMs - s.plannedMs).toList()),
                                "successfulP95Ms",
                                latency));
                int target =
                        switch (type) {
                            case "queued", "read" -> 200;
                            case "redeem" -> 300;
                            case "direct" -> 500;
                            default -> Integer.MAX_VALUE;
                        };
                goals &= good.size() == group.size() && latency <= target;
            }
            if (mixed) {
                var supplierLatency = new ArrayList<Long>();
                var supplierStarts = new HashMap<Long, Long>();
                samples.stream()
                        .filter(s -> s.event.type.equals("supplier"))
                        .forEach(s -> supplierStarts.put(s.user, s.plannedMs));
                boolean matched = true;
                Map<Long, String> fulfilledSupplier = new HashMap<>();
                for (var row :
                        jdbc.queryForList(
                                """
                    SELECT o.user_id,o.id,o.request_no,v.supplier_voucher_ref,CAST(UNIX_TIMESTAMP(o.completed_at)*1000 AS SIGNED) AS done_ms
                    FROM fulfillment_orders o JOIN user_vouchers v ON v.order_id=o.id WHERE o.campaign_id=?
                    """,
                                supplierCampaign)) {
                    fulfilledSupplier.put(
                            ((Number) row.get("user_id")).longValue(), row.get("id").toString());
                    var ref = remote.get(row.get("request_no").toString());
                    matched &=
                            ref != null && ref.voucherRef().equals(row.get("supplier_voucher_ref"));
                    supplierLatency.add(
                            ((Number) row.get("done_ms")).longValue()
                                    - supplierStarts.get(
                                            ((Number) row.get("user_id")).longValue()));
                }
                var bank = accounting.inspect(fixture);
                Map<Long, String> localVouchers =
                        facts("SELECT user_id,id FROM user_vouchers WHERE campaign_id=?", direct);
                Map<Long, String> redemptionReceipts =
                        facts(
                                """
                        SELECT v.user_id,r.id FROM user_vouchers v JOIN redemption_records r ON r.voucher_id=v.id
                        WHERE v.campaign_id=? AND r.store_id=v.store_id
                        """,
                                fixture);
                long mismatch =
                        samples.stream()
                                .filter(Sample::valid)
                                .filter(
                                        s ->
                                                switch (s.event.type) {
                                                    case "direct" ->
                                                            !Objects.equals(
                                                                    s.resourceId,
                                                                    localVouchers.get(s.user));
                                                    case "supplier" ->
                                                            !Objects.equals(
                                                                    s.resourceId,
                                                                    fulfilledSupplier.get(s.user));
                                                    case "redeem" ->
                                                            !Objects.equals(
                                                                    s.resourceId,
                                                                    redemptionReceipts.get(s.user));
                                                    default -> false;
                                                })
                                .count();
                matched &= remote.size() - remoteBefore == supplierLatency.size();
                report.put("missingOrMismatchedBusinessFacts", mismatch);
                consistent &=
                        matched
                                && bank.consistent()
                                && mismatch == 0
                                && accounting.inspect(direct).consistent()
                                && accounting.inspect(supplierCampaign).consistent();
                report.put("supplierRequestToVoucherP95Ms", p95(supplierLatency));
                report.put("supplierVouchersMatched", matched);
                report.put("redemptions", bank.redemptionCount());
                goals &=
                        supplierLatency.size() == 2 * mixedSeconds
                                && p95(supplierLatency) <= 2000
                                && bank.redemptionCount() == 10 * mixedSeconds;
            }
            report.put("flows", byFlow);
            report.put("consistent", consistent);
            report.put("targetMet", consistent && goals);
            if (monitoring.isDone()) monitoring.get();
            monitoring.cancel(false);
            report.put("peakTrackedPending", peakPending.get());
            report.put("maxObservedOldestAgeMs", oldestAge.get());
            report.put(
                    "peakAcceptedPerSecond",
                    hotSamples.stream()
                            .filter(Sample::valid)
                            .collect(
                                    java.util.stream.Collectors.groupingBy(
                                            s -> (s.responseMs - startMs) / 1000,
                                            java.util.stream.Collectors.counting()))
                            .values()
                            .stream()
                            .mapToLong(Long::longValue)
                            .max()
                            .orElse(0));
            report.put(
                    "distinctAccepted",
                    hotSamples.stream()
                            .filter(Sample::valid)
                            .map(Sample::claimId)
                            .distinct()
                            .count());
            return report;
        }
    }

    private static void add(List<Event> plan, String type, int rate, int count, int startSeconds) {
        for (int i = 0; i < count; i++)
            plan.add(
                    new Event(
                            type,
                            i,
                            TimeUnit.SECONDS.toNanos(startSeconds) + i * 1_000_000_000L / rate));
    }

    private Sample execute(
            Event e, long planned, long hot, long direct, long partner, List<Coupon> cards) {
        long started = System.currentTimeMillis();
        int i = e.index;
        var account = users.get(i % users.size());
        try {
            long id =
                    switch (e.type) {
                        case "queued" -> hot;
                        case "direct" -> direct;
                        default -> partner;
                    };
            Coupon card = null;
            Response response;
            if (e.type.equals("read") || e.type.equals("redeem")) {
                int j = i % cards.size();
                card = cards.get(j);
                account = users.get(j);
                response =
                        e.type.equals("read")
                                ? call(account, "/api/me/vouchers/" + card.id, null, Map.of())
                                : call(
                                        clerk,
                                        "/api/clerk/redemptions",
                                        "{\"code\":\"" + card.code + "\"}",
                                        Map.of());
            } else {
                response = call(account, "/api/campaigns/" + id + "/claim", "", Map.of());
            }
            var data = response.body.path("data");
            boolean valid =
                    response.body.path("code").asString("").equals("OK")
                            && switch (e.type) {
                                case "queued" ->
                                        response.status == 202
                                                && data.hasNonNull("ticket")
                                                && data.hasNonNull("claimId");
                                case "direct" ->
                                        response.status == 201 && data.hasNonNull("voucherId");
                                case "supplier" ->
                                        response.status == 202 && data.hasNonNull("orderId");
                                case "read" ->
                                        response.status == 200
                                                && data.path("id").asLong() == card.id;
                                case "redeem" ->
                                        response.status == 200
                                                && data.hasNonNull("id")
                                                && data.path("voucherId").asLong() == card.id
                                                && !data.path("replayed").asBoolean(true);
                                default -> false;
                            };
            return new Sample(
                    e,
                    account.id,
                    planned,
                    started,
                    System.currentTimeMillis(),
                    response.status,
                    valid,
                    response.status + "_" + response.body.path("code").asString("INVALID"),
                    switch (e.type) {
                        case "direct" -> data.path("voucherId").asString(null);
                        case "supplier" -> data.path("orderId").asString(null);
                        case "redeem" -> data.path("id").asString(null);
                        default -> null;
                    },
                    data.path("claimId").asString(null),
                    data.path("ticket").asString(null));
        } catch (Exception ex) {
            return new Sample(
                    e,
                    account.id,
                    planned,
                    started,
                    System.currentTimeMillis(),
                    0,
                    false,
                    ex.getClass().getSimpleName(),
                    null,
                    null,
                    null);
        }
    }

    private long verifyTickets(List<Sample> samples, Map<Long, Decision> byUser) throws Exception {
        try (var pool = Executors.newFixedThreadPool(12)) {
            var calls = new ArrayList<Callable<Boolean>>();
            for (Sample s : samples)
                if (s.valid)
                    calls.add(
                            () -> {
                                Decision d = byUser.get(s.user);
                                var reply =
                                        call(
                                                users.get(s.event.index),
                                                "/api/me/claims/" + s.claimId,
                                                null,
                                                Map.of("X-Claim-Ticket", s.ticket));
                                JsonNode result = reply.body.path("data");
                                if (reply.status != 200
                                        || d == null
                                        || !s.claimId.equals(result.path("claimId").asString("")))
                                    return false;
                                return d.voucher != null
                                        ? "FULFILLED".equals(result.path("status").asString(""))
                                                && d.voucher.equals(
                                                        result.path("voucherId").asString(""))
                                        : "REJECTED".equals(result.path("status").asString(""))
                                                && Objects.equals(
                                                        d.rejection,
                                                        result.path("reason").asString(null));
                            });
            long mismatches = 0;
            for (var f : pool.invokeAll(calls)) {
                try {
                    if (!f.get()) mismatches++;
                } catch (ExecutionException ex) {
                    mismatches++;
                }
            }
            return mismatches;
        }
    }

    private List<Coupon> seedCards(long campaign, int count) throws Exception {
        try (var pool = Executors.newFixedThreadPool(8)) {
            List<Callable<Object>> tasks = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                long user = users.get(i).id;
                tasks.add(
                        () ->
                                tx.execute(
                                        s ->
                                                claims.createForUserInCurrentTransaction(
                                                        campaign, user)));
            }
            for (var f : pool.invokeAll(tasks)) f.get();
        }
        return jdbc.query(
                "SELECT id,redemption_code FROM user_vouchers WHERE campaign_id=? ORDER BY user_id",
                (r, i) -> new Coupon(r.getLong(1), r.getString(2)),
                campaign);
    }

    private long campaign(int stock, String mode, boolean partner) {
        String name = UUID.randomUUID().toString();
        int buckets = partner ? 1 : Integer.getInteger("vf.load.buckets", 8);
        jdbc.update(
                """
                INSERT INTO campaigns(name,total_stock,stock_bucket_count,status,start_at,end_at,redeem_end_at,
                  fulfillment_mode,claim_mode,created_by,store_id,redeemable_item,usage_rules,supplier_id,product_code,contract_version)
                SELECT ?,?,?,'ACTIVE',NOW()-INTERVAL 1 HOUR,NOW()+INTERVAL 2 HOUR,NOW()+INTERVAL 1 DAY,
                       ?,?,id,?,'Coffee','In store',?,?,? FROM users WHERE username='admin-demo'
                """,
                name,
                stock,
                buckets,
                partner ? "SUPPLIER" : "LOCAL",
                mode,
                testStoreId(),
                partner ? "simulator" : null,
                partner ? "course" : null,
                partner ? "v1" : null);
        long id = count("SELECT id FROM campaigns WHERE name=?", name);
        campaigns.initializeBuckets(id);
        return id;
    }

    private List<Account> accounts(int size) throws Exception {
        var names = new ArrayList<Object[]>();
        for (int i = 0; i < size; i++) names.add(new Object[] {"queue-load-" + i});
        jdbc.batchUpdate(
                "INSERT INTO users(username,password_hash,role) VALUES(?,'fixture','USER')", names);
        var ids =
                jdbc.queryForList(
                        "SELECT id FROM users WHERE username LIKE 'queue-load-%' ORDER BY id",
                        Long.class);
        try (var pool = Executors.newFixedThreadPool(16)) {
            List<Callable<Account>> tasks = new ArrayList<>();
            for (long id : ids) tasks.add(() -> account(id, "queue-" + id, Role.USER, sessions));
            var result = new ArrayList<Account>();
            for (var f : pool.invokeAll(tasks)) result.add(f.get());
            return result;
        }
    }

    private long clerkId() {
        jdbc.update(
                "INSERT INTO users(username,password_hash,role,store_id) VALUES('queue-clerk','fixture','CLERK',?)",
                testStoreId());
        return count("SELECT id FROM users WHERE username=?", "queue-clerk");
    }

    private <S extends Session> Account account(
            long id, String name, Role role, SessionRepository<S> repository) throws Exception {
        var context = SecurityContextHolder.createEmptyContext();
        var principal = new LoginPrincipal(id, name, role, null);
        context.setAuthentication(
                UsernamePasswordAuthenticationToken.authenticated(
                        principal, null, principal.getAuthorities()));
        var session = repository.createSession();
        session.setAttribute(
                HttpSessionSecurityContextRepository.SPRING_SECURITY_CONTEXT_KEY, context);
        repository.save(session);
        String cookie =
                "SESSION="
                        + Base64.getEncoder()
                                .encodeToString(session.getId().getBytes(StandardCharsets.UTF_8));
        var csrf = call(new Account(id, cookie, ""), "/api/auth/csrf", null, Map.of());
        assertThat(csrf.status).isEqualTo(200);
        return new Account(id, cookie, csrf.body.path("data").path("token").asString());
    }

    private Response call(Account a, String path, String body, Map<String, String> headers)
            throws Exception {
        var req =
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                        .header("Cookie", a.cookie)
                        .timeout(Duration.ofSeconds(12));
        headers.forEach(req::header);
        if (body != null)
            req.header("X-CSRF-TOKEN", a.csrf)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body));
        var reply = http.send(req.build(), HttpResponse.BodyHandlers.ofString());
        return new Response(reply.statusCode(), json.readTree(reply.body()));
    }

    private HttpServer startSupplier() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/supplier/fulfillments",
                exchange -> {
                    try (exchange) {
                        SupplierProtocol.Result result;
                        if (exchange.getRequestMethod().equals("POST")) {
                            var request =
                                    json.readValue(
                                            exchange.getRequestBody(),
                                            SupplierProtocol.IssueRequest.class);
                            result =
                                    remote.computeIfAbsent(
                                            request.requestNo(),
                                            k ->
                                                    new SupplierProtocol.Result(
                                                            k,
                                                            request.productCode(),
                                                            request.subjectRef(),
                                                            "SUCCEEDED",
                                                            1L,
                                                            "bench-" + k));
                        } else {
                            var path = exchange.getRequestURI().getPath();
                            result = remote.get(path.substring(path.lastIndexOf('/') + 1));
                            if (result == null)
                                result =
                                        new SupplierProtocol.Result(
                                                null, null, null, "NOT_FOUND", null, null);
                        }
                        byte[] data = json.writeValueAsBytes(result);
                        exchange.sendResponseHeaders(200, data.length);
                        exchange.getResponseBody().write(data);
                    }
                });
        server.start();
        supplier.setBaseUrl("http://127.0.0.1:" + server.getAddress().getPort());
        return server;
    }

    private Map<Long, String> facts(String sql, long campaign) {
        Map<Long, String> result = new HashMap<>();
        jdbc.query(
                sql,
                rs -> {
                    result.put(rs.getLong(1), rs.getString(2));
                },
                campaign);
        return result;
    }

    private long count(String sql, Object id) {
        return jdbc.queryForObject(sql, Long.class, id);
    }

    private static long p95(List<Long> samples) {
        if (samples.isEmpty()) return -1;
        var sorted = new ArrayList<>(samples);
        Collections.sort(sorted);
        return sorted.get((int) Math.ceil(sorted.size() * 0.95) - 1);
    }
}
