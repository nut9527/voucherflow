package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.voucherflow.QueuedClaimLoadCheck.Account;
import com.example.voucherflow.infrastructure.RocketMqRuntime;
import com.example.voucherflow.queue.ClaimCommand;
import com.example.voucherflow.queue.ClaimQueueProperties;
import com.example.voucherflow.queue.MeasuredBrokerAdmissions;
import com.example.voucherflow.support.IsolatedRocketMq;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.example.voucherflow.support.SessionApi;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.session.SessionRepository;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.ObjectMapper;

/** 固定到达的营业混合测试。每轮更换活动，相同账号在该轮只第一次送入 Broker。 */
@Testcontainers
class BrokerStoreLoadCheck extends MySqlIntegrationTest {
    static final int RATE = Integer.getInteger("vf.mix.rate", 80);
    static final int LIMIT = Integer.getInteger("vf.mix.limit", 120);
    static final int SECONDS = Integer.getInteger("vf.mix.seconds", 4);
    static final String ORDER = System.getProperty("vf.mix.order", "ABBA");
    static final int WARM_SECONDS = 3;
    static final int OLD = 12;
    static final int REDEEMS = 6;
    static final int SQL = 8;
    static final String PASSWORD = "test-only-User-123";
    static final IsolatedRocketMq MQ = new IsolatedRocketMq();

    @Container
    static final GenericContainer<?> CACHE =
            new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry p) {
        MQ.start();
        p.add("spring.data.redis.host", CACHE::getHost);
        p.add("spring.data.redis.port", () -> CACHE.getMappedPort(6379));
        p.add("spring.datasource.hikari.maximum-pool-size", () -> 10);
        p.add("voucherflow.write-isolation.enabled", () -> true);
        p.add("voucherflow.write-isolation.redeem-connections", () -> 2);
        p.add("voucherflow.session-store", () -> "redis");
        p.add("voucherflow.cache.enabled", () -> true);
        p.add("voucherflow.rate-limit.enabled", () -> true);
        p.add("voucherflow.rate-limit.queued-rate", () -> LIMIT);
        p.add("voucherflow.rate-limit.queued-burst", () -> Math.max(1, LIMIT / 4));
        p.add("voucherflow.messaging.endpoints", MQ::endpoint);
        p.add("voucherflow.messaging.enabled", () -> true);
        p.add(
                "voucherflow.messaging.ticket-secret",
                () -> "load-check-only-not-a-real-key-ef13891");
        p.add("voucherflow.messaging.worker-rate", () -> 160);
        p.add("voucherflow.messaging.service-rate", () -> 160);
        p.add("voucherflow.messaging.inbox-route-enabled", () -> true);
        p.add("voucherflow.messaging.inbox-producer-enabled", () -> true);
        p.add("voucherflow.messaging.inbox-worker-enabled", () -> true);
        p.add("voucherflow.messaging.inbox-capacity-per-campaign", () -> 128);
        p.add("voucherflow.inventory.unit-pool-publication-enabled", () -> true);
        p.add("voucherflow.inventory.single-ledger", () -> true);
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class Control {
        @Bean
        @Primary
        MeasuredBrokerAdmissions measured(
                JdbcTemplate jdbc, ClaimQueueProperties props, MeterRegistry metrics) {
            return new MeasuredBrokerAdmissions(jdbc, props, metrics);
        }
    }

    @AfterAll
    static void closeBroker(@Autowired RocketMqRuntime mq) throws Exception {
        try {
            mq.close();
        } finally {
            MQ.close();
        }
    }

    @Autowired MeasuredBrokerAdmissions ledger;
    @Autowired SessionRepository<?> sessions;
    @Autowired MeterRegistry meters;
    @Autowired TransactionTemplate tx;
    @Autowired RocketMqRuntime broker;
    @Autowired ObjectMapper json;
    private HttpClient client;
    private SessionApi admin, cashier;
    private String base;
    private long known;
    private List<Account> people;
    private final List<String> clerks = new ArrayList<>();

    @Test
    @Timeout(230)
    void compareAdditionalWritesWithTheSameStoreTraffic() throws Exception {
        assertThat(RATE).isBetween(20, 600);
        assertThat(LIMIT).isBetween(20, 1000);
        assertThat(SECONDS).isBetween(2, 8);
        assertThat(ORDER).matches("[AB]{2,4}").contains("A", "B");
        assertThat(2 + 2 * WARM_SECONDS + ORDER.length() * SECONDS)
                .as("Include setup and warm-up logins in the shared 30/minute allowance")
                .isLessThanOrEqualTo(30);
        base = "http://127.0.0.1:" + port;
        admin = new SessionApi(base, "admin-demo", "test-only-Admin-123");
        int longest = Math.max(SECONDS, WARM_SECONDS);
        for (int i = 0; i < longest; i++) {
            String clerk = "mix-cashier-" + i;
            jdbc.update(
                    """
                    INSERT INTO users(username,password_hash,role,store_id)
                    SELECT ?,password_hash,'CLERK',? FROM users WHERE username='user-demo'
                    """,
                    clerk,
                    testStoreId());
            clerks.add(clerk);
        }
        cashier = new SessionApi(base, clerks.getFirst(), PASSWORD);
        people = SqlCapacityAccounts.prepare(jdbc, sessions, (RATE + SQL) * longest + OLD);
        await().atMost(Duration.ofSeconds(35)).until(broker::ready);
        try (var transport = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()) {
            client = transport;
            var rounds = new ArrayList<Map<String, Object>>();
            known = campaign("BROKER", 2);
            // 同号读流量固定查一笔已有决定的旧单，两组都不会依赖 V21 记录。
            ledger.reset(false);
            assertThat(submit(people.getFirst(), known, 202)).isEqualTo(202);
            await().atMost(Duration.ofSeconds(25)).until(() -> issued(known) == 1);
            var durability =
                    jdbc.queryForMap(
                            """
                    SELECT @@binlog_group_commit_sync_delay AS delayUs, @@sync_binlog AS syncBinlog,
                        @@innodb_flush_log_at_trx_commit AS flushAtCommit
                    """);
            for (boolean enabled : List.of(false, true)) {
                var warm = runRound(enabled, WARM_SECONDS, RATE);
                System.out.println("VF_MIX_WARM " + json.writeValueAsString(warm));
                assertThat(warm.get("valid")).isEqualTo(true);
            }
            for (char mode : ORDER.toCharArray()) {
                var report = runRound(mode == 'B', SECONDS, RATE);
                rounds.add(report);
                System.out.println("VF_MIX " + json.writeValueAsString(report));
            }
            var out = Files.createDirectories(Path.of("target", "broker-store-load"));
            Files.writeString(
                    out.resolve("result.json"),
                    json.writerWithDefaultPrettyPrinter()
                            .writeValueAsString(
                                    Map.of(
                                            "rate",
                                            RATE,
                                            "seconds",
                                            SECONDS,
                                            "limit",
                                            LIMIT,
                                            "burst",
                                            LIMIT / 4,
                                            "order",
                                            ORDER,
                                            "workerRate",
                                            160,
                                            "mysql",
                                            durability,
                                            "poolSampleMs",
                                            2,
                                            "warmSecondsPerMode",
                                            WARM_SECONDS,
                                            "rounds",
                                            rounds)));
            for (var row : rounds)
                assertThat(row.get("valid"))
                        .as("Inspect broker-store-load/result.json")
                        .isEqualTo(true);
        }
    }

    private long campaign(String route, int count) throws Exception {
        var now = Instant.now();
        var draft =
                json.createObjectNode()
                        .put("storeId", testStoreId())
                        .put("name", "门店混流-" + route)
                        .put("description", "隔离对照")
                        .put("redeemableItem", "咖啡")
                        .put("usageRules", "门店一杯")
                        .put("claimMode", "DIRECT".equals(route) ? "DIRECT" : "QUEUED")
                        .put("fulfillmentMode", "LOCAL")
                        .put("totalStock", count)
                        .put("startAt", now.minusSeconds(60).toString())
                        .put("endAt", now.plusSeconds(3600).toString())
                        .put("redeemEndAt", now.plusSeconds(7200).toString());
        if (!"DIRECT".equals(route))
            draft.put("claimEngineVersion", "BROKER".equals(route) ? 1 : 2)
                    .put("claimDispatch", route);
        long id = admin.call("POST", "/api/admin/campaigns", draft, 201).path("id").asLong();
        admin.call("POST", "/api/admin/campaigns/" + id + "/publish", null, 200);
        return id;
    }

    private record Job(String kind, long offset, Callable<Integer> request) {}

    private record Sample(String kind, int status, long delayUs, long responseUs, long endNanos) {}

    private int submit(Account user, long campaign, int expected) throws Exception {
        var request =
                HttpRequest.newBuilder(URI.create(base + "/api/campaigns/" + campaign + "/claim"))
                        .header("Cookie", user.cookie())
                        .header("X-CSRF-TOKEN", user.csrf())
                        .header("Content-Type", "application/json")
                        .timeout(Duration.ofSeconds(8))
                        .POST(HttpRequest.BodyPublishers.ofString("{}"))
                        .build();
        var response = client.send(request, BodyHandlers.ofString());
        if (response.statusCode() == 202
                && expected == 202
                && !json.readTree(response.body())
                        .path("data")
                        .path("claimId")
                        .asString()
                        .equals(ClaimCommand.idFor(campaign, user.id()).toString())) return -2;
        return response.statusCode();
    }

    private int lookup(Account user, long campaign) throws Exception {
        var request =
                HttpRequest.newBuilder(URI.create(base + "/api/me/claims/by-campaign/" + campaign))
                        .header("Cookie", user.cookie())
                        .timeout(Duration.ofSeconds(8))
                        .GET()
                        .build();
        var response = client.send(request, BodyHandlers.ofString());
        if (response.statusCode() == 200
                && !json.readTree(response.body())
                        .path("data")
                        .path("claimId")
                        .asString()
                        .equals(ClaimCommand.idFor(campaign, user.id()).toString())) return -2;
        return response.statusCode();
    }

    // 在本轮运行前创建已占名额的旧申请，延迟到同一秒变为可消费，避免被提前排空。
    private void oldInbox(long campaign) {
        tx.executeWithoutResult(
                s -> {
                    for (int i = 1; i <= OLD; i++) {
                        long id = people.get(people.size() - i).id();
                        assertThat(
                                        jdbc.update(
                                                "UPDATE claim_inbox_slots SET occupied=TRUE WHERE campaign_id=? AND slot_id=?",
                                                campaign,
                                                i))
                                .isOne();
                        jdbc.update(
                                """
                        INSERT INTO claim_inbox(claim_id,campaign_id,user_id,slot_id,accepted_at,status,available_at)
                        VALUES(?,?,?,?,UTC_TIMESTAMP(3)-INTERVAL 2 SECOND,'PENDING',UTC_TIMESTAMP(3)+INTERVAL 1 SECOND)
                        """,
                                ClaimCommand.idFor(campaign, id).toString(),
                                campaign,
                                id,
                                i);
                    }
                });
    }

    private List<Job> jobs(long hot, long sql, long direct, int seconds, int rate)
            throws Exception {
        List<Job> jobs = new ArrayList<>();
        for (int i = 0; i < rate * seconds; i++) {
            var actor = people.get(i);
            jobs.add(new Job("broker", i * 1_000_000_000L / rate, () -> submit(actor, hot, 202)));
        }
        for (int i = 0; i < SQL * seconds; i++) {
            var actor = people.get(rate * seconds + i);
            jobs.add(
                    new Job(
                            "sql",
                            (i * 1000L + 450) * 1_000_000L / SQL,
                            () -> submit(actor, sql, 202)));
        }
        for (int i = 0; i < REDEEMS * seconds; i++)
            assertThat(submit(people.get(i), direct, 201)).isEqualTo(201);
        var codes =
                jdbc.queryForList(
                        "SELECT redemption_code FROM user_vouchers WHERE campaign_id=? ORDER BY id",
                        String.class,
                        direct);
        assertThat(codes).hasSize(REDEEMS * seconds);
        for (int i = 0; i < codes.size(); i++) {
            var code = codes.get(i);
            jobs.add(
                    new Job(
                            "redeem",
                            (i * 1000L + 300) * 1_000_000L / REDEEMS,
                            () -> {
                                var response =
                                        cashier.exchange(
                                                "POST",
                                                "/api/clerk/redemptions",
                                                Map.of("code", code),
                                                Map.of(),
                                                BodyHandlers.ofString());
                                if (response.statusCode() == 200
                                        && json.readTree(response.body())
                                                .path("data")
                                                .path("replayed")
                                                .asBoolean()) return -2;
                                return response.statusCode();
                            }));
        }
        for (int i = 0; i < seconds; i++) {
            var clerk = clerks.get(i);
            jobs.add(
                    new Job(
                            "login",
                            i * 1_000_000_000L + 250_000_000L,
                            () -> {
                                new SessionApi(base, clerk, PASSWORD);
                                return 200;
                            }));
        }
        for (int i = 0; i < seconds * 10; i++)
            jobs.add(
                    new Job(
                            "lookup",
                            i * 100_000_000L + 65_000_000L,
                            () -> lookup(people.getFirst(), known)));
        jobs.sort(Comparator.comparingLong(Job::offset));
        return jobs;
    }

    private static Sample issue(Job job, long due) {
        long start = System.nanoTime();
        int status;
        try {
            status = job.request().call();
        } catch (Exception | AssertionError e) {
            status = -1;
        }
        long end = System.nanoTime();
        return new Sample(job.kind(), status, (start - due) / 1000, (end - start) / 1000, end);
    }

    private int count(String query, long campaign) {
        return jdbc.queryForObject(query, Integer.class, campaign);
    }

    private int issued(long campaign) {
        return count(
                "SELECT COUNT(*) FROM claim_results WHERE campaign_id=? AND order_id IS NOT NULL",
                campaign);
    }

    private long borrows() {
        return meters.find("hikaricp.connections.acquire").timers().stream()
                .mapToLong(io.micrometer.core.instrument.Timer::count)
                .sum();
    }

    private Map<String, Object> runRound(boolean enabled, int seconds, int rate) throws Exception {
        long hot = campaign("BROKER", seconds * rate + 1);
        long sql = campaign("SQL_INBOX", OLD + seconds * SQL + 1);
        long direct = campaign("DIRECT", REDEEMS * seconds);
        var jobs = jobs(hot, sql, direct, seconds, rate);
        assertThat(count("SELECT COUNT(*) FROM broker_claim_admissions WHERE campaign_id=?", hot))
                .isZero();
        var pool = jdbc.getDataSource().unwrap(HikariDataSource.class);
        var bean = pool.getHikariPoolMXBean();
        var active = new AtomicInteger();
        var waiting = new AtomicInteger();
        var blocked = new AtomicInteger();
        var ticks = new AtomicInteger();
        var samples = new ArrayList<Sample>();
        long start, requestsFinished, borrowed;
        oldInbox(sql);
        ledger.reset(enabled);
        try (var sampler = Executors.newSingleThreadScheduledExecutor();
                var load = Executors.newVirtualThreadPerTaskExecutor()) {
            var sampling =
                    sampler.scheduleAtFixedRate(
                            () -> {
                                active.accumulateAndGet(bean.getActiveConnections(), Math::max);
                                int queue = bean.getThreadsAwaitingConnection();
                                waiting.accumulateAndGet(queue, Math::max);
                                if (queue > 0) blocked.incrementAndGet();
                                ticks.incrementAndGet();
                            },
                            0,
                            2,
                            TimeUnit.MILLISECONDS);
            var work = new ArrayList<Future<Sample>>();
            long beginBorrows = borrows();
            start = System.nanoTime();
            for (var job : jobs) {
                long due = start + job.offset();
                for (long remaining; (remaining = due - System.nanoTime()) > 0; )
                    LockSupport.parkNanos(remaining);
                work.add(load.submit(() -> issue(job, due)));
            }
            for (var future : work) samples.add(future.get());
            requestsFinished = System.nanoTime();
            borrowed = borrows() - beginBorrows;
            sampling.cancel(true);
        }

        var out = new LinkedHashMap<String, Object>();
        out.put("mode", enabled ? "B" : "A");
        int expected = successes(samples, "broker", 202);
        int sqlAccepted = successes(samples, "sql", 202);
        long deadline = requestsFinished + TimeUnit.SECONDS.toNanos(18);
        while ((issued(hot) < expected || issued(sql) < OLD + sqlAccepted)
                && System.nanoTime() < deadline) Thread.sleep(50);
        int decisions = issued(hot);
        int sqlDecisions = issued(sql);
        long drained = System.nanoTime();
        out.put("httpMs", (requestsFinished - start) / 1_000_000);
        out.put("drainMs", (drained - requestsFinished) / 1_000_000);
        out.put(
                "pool",
                Map.of(
                        "shared",
                        pool.getMaximumPoolSize(),
                        "peakActive",
                        active.get(),
                        "peakWaiting",
                        waiting.get(),
                        "waitingSamples",
                        blocked.get(),
                        "samples",
                        ticks.get(),
                        "acquisitions",
                        borrowed));
        var journal = ledger.snapshot();
        out.put("ledger", journal);
        // samples 按发压计划排序，成功的第 i 位参与者必须有相同领取号、归属和唯一的券。
        var receiptIds = new HashSet<String>();
        var brokerRequests = samples.stream().filter(s -> s.kind().equals("broker")).toList();
        for (int i = 0; i < brokerRequests.size(); i++) {
            if (brokerRequests.get(i).status() == 202)
                receiptIds.add(ClaimCommand.idFor(hot, people.get(i).id()).toString());
        }
        var decidedIds =
                jdbc.queryForList(
                        """
                SELECT r.claim_id FROM claim_results r
                JOIN fulfillment_orders o ON o.id=r.order_id AND o.campaign_id=r.campaign_id AND o.user_id=r.user_id
                JOIN user_vouchers v ON v.order_id=o.id AND v.campaign_id=r.campaign_id AND v.user_id=r.user_id
                WHERE r.campaign_id=?
                """,
                        String.class,
                        hot);
        var confirmedIds =
                jdbc.queryForList(
                        """
                SELECT a.claim_id FROM broker_claim_admissions a JOIN claim_results r
                  ON r.claim_id=a.claim_id AND r.campaign_id=a.campaign_id AND r.user_id=a.user_id
                WHERE a.campaign_id=? AND a.confirmed_at IS NOT NULL
                """,
                        String.class,
                        hot);
        boolean identitiesMatch =
                receiptIds.equals(new HashSet<>(decidedIds))
                        && (!enabled || receiptIds.equals(new HashSet<>(confirmedIds)));
        int ledgerRows =
                count("SELECT COUNT(*) FROM broker_claim_admissions WHERE campaign_id=?", hot);
        int confirmed = confirmedIds.size();
        long oldMinId = people.get(people.size() - OLD).id();
        int oldDone =
                count(
                        "SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=? AND status='DONE' AND user_id>="
                                + oldMinId,
                        sql);
        int occupied =
                count(
                        "SELECT COUNT(*) FROM claim_inbox_slots WHERE campaign_id=? AND occupied",
                        sql);
        int redeemed =
                count(
                        "SELECT COUNT(*) FROM user_vouchers WHERE campaign_id=? AND used_at IS NOT NULL",
                        direct);
        out.put(
                "settled",
                Map.of(
                        "broker",
                        decisions,
                        "confirmed",
                        confirmed,
                        "sql",
                        sqlDecisions,
                        "oldDone",
                        oldDone,
                        "identitiesMatch",
                        identitiesMatch,
                        "ledgerRows",
                        ledgerRows,
                        "occupied",
                        occupied,
                        "redeemed",
                        redeemed,
                        "totalIssuedPerSec",
                        decisions * 1000L / Math.max(1L, (drained - start) / 1_000_000)));
        var oldMs =
                jdbc.queryForList(
                        """
                SELECT TIMESTAMPDIFF(MICROSECOND,i.available_at,r.decided_at) DIV 1000
                FROM claim_inbox i JOIN claim_results r ON r.claim_id=i.claim_id
                WHERE i.campaign_id=? AND i.user_id>=? ORDER BY 1
                """,
                        Long.class,
                        sql,
                        oldMinId);
        out.put(
                "oldDueToDecisionP95Ms",
                percentile(oldMs.stream().mapToLong(Long::longValue).toArray()));

        boolean valid =
                identitiesMatch
                        && ledgerRows == confirmed
                        && confirmed == (enabled ? expected : 0)
                        && journal.get("boundAtSend") == 0
                        && journal.get("begin") == confirmed
                        && journal.get("confirm") == confirmed
                        && journal.get("acquisitions")
                                == 2L * confirmed + journal.get("lookupBatches")
                        && (enabled || journal.get("confirmedLookups") == 0)
                        && decisions == expected
                        && expected > 0
                        && borrowed > 0
                        && pool.getMaximumPoolSize() == 8
                        && sqlDecisions == OLD + sqlAccepted
                        && occupied == 0
                        && oldDone == OLD
                        && redeemed == REDEEMS * seconds;
        for (String kind : List.of("broker", "redeem", "login", "lookup", "sql")) {
            var group = samples.stream().filter(s -> s.kind().equals(kind)).toList();
            int planned = (int) jobs.stream().filter(j -> j.kind().equals(kind)).count();
            var codes = new TreeMap<Integer, Integer>();
            for (var s : group) codes.merge(s.status(), 1, Integer::sum);
            int success = kind.equals("broker") || kind.equals("sql") ? 202 : 200;
            var ok = group.stream().filter(s -> s.status() == success).toList();
            int accepted = ok.size();
            int throttled = kind.equals("broker") ? codes.getOrDefault(429, 0) : 0;
            valid &= accepted + throttled == planned;
            if (kind.equals("broker")) {
                if (rate <= LIMIT) valid &= throttled == 0;
                if (rate > LIMIT + LIMIT / 4) valid &= throttled > 0;
                if (enabled) valid &= journal.get("confirmedLookups") == throttled;
            }
            out.put(
                    kind,
                    Map.of(
                            "planned",
                            planned,
                            "sent",
                            group.size(),
                            "missing",
                            planned - group.size(),
                            "statuses",
                            codes,
                            "success",
                            accepted,
                            "withinWindow",
                            ok.stream()
                                    .filter(s -> s.endNanos() - start <= seconds * 1_000_000_000L)
                                    .count(),
                            "p95Us",
                            percentile(
                                    ok.stream().mapToLong(Sample::responseUs).sorted().toArray()),
                            "launchP95Us",
                            percentile(
                                    group.stream().mapToLong(Sample::delayUs).sorted().toArray()),
                            "scheduledP95Us",
                            percentile(
                                    ok.stream()
                                            .mapToLong(s -> s.delayUs() + s.responseUs())
                                            .sorted()
                                            .toArray()),
                            "limitedP95Us",
                            percentile(
                                    group.stream()
                                            .filter(s -> s.status() == 429)
                                            .mapToLong(Sample::responseUs)
                                            .sorted()
                                            .toArray())));
        }
        out.put("valid", valid);
        return out;
    }

    private static int successes(List<Sample> samples, String kind, int status) {
        return (int)
                samples.stream().filter(s -> s.kind().equals(kind) && s.status() == status).count();
    }

    private static long percentile(long[] sorted) {
        return sorted.length == 0 ? -1 : sorted[(sorted.length * 95 + 99) / 100 - 1];
    }
}
