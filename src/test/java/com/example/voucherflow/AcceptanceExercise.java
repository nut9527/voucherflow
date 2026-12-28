package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.QueuedClaimLoadCheck.Account;
import com.example.voucherflow.QueuedClaimLoadCheck.Decision;
import com.example.voucherflow.QueuedClaimLoadCheck.Response;
import com.example.voucherflow.queue.ClaimCommand;
import java.net.Socket;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.springframework.jdbc.core.JdbcTemplate;

/** Faults are confined to a fresh campaign after the measured traffic and its audit. */
final class AcceptanceExercise {
    private static final int CONCURRENCY = 16;
    private final QueuedClaimLoadCheck driver;
    private final DeployedPeers peers;
    private final JdbcTemplate jdbc;
    private final long campaign;
    private final String claim;
    private final String lookup;
    private final Account concurrent, disconnected, stranger;

    AcceptanceExercise(
            QueuedClaimLoadCheck driver, DeployedPeers peers, JdbcTemplate jdbc, long campaign) {
        this.driver = driver;
        this.peers = peers;
        this.jdbc = jdbc;
        this.campaign = campaign;
        this.claim = "/api/campaigns/" + campaign + "/claim";
        this.lookup = "/api/me/claims/by-campaign/" + campaign + "?includeVoucher=true";
        concurrent = driver.users.get(0);
        disconnected = driver.users.get(1);
        stranger = driver.users.get(2);
    }

    Map<String, Object> run() throws Exception {
        var evidence = new LinkedHashMap<String, Object>();
        System.out.println("P3 checking concurrent retries and a lost response");
        String metric = "vf.claim.inbox.admission.replay.joined";
        long joined = driver.counterAt(peers.hotPort(), metric);
        String originalTicket;
        try {
            peers.pauseWorkers();
            var first = submitTogether(false);
            evidence.put("initialHttp", first);
            evidence.put("joinedBeforeCommit", driver.counterAt(peers.hotPort(), metric) - joined);
            assertThat(first.getOrDefault(202, 0)).isPositive();
            checkState(1, false);
            var confirmed = submitTogether(true);
            assertThat(confirmed.getOrDefault(202, 0)).isEqualTo(CONCURRENCY);
            evidence.put("replay202", confirmed.get(202));
            originalTicket = receipt(concurrent, call(concurrent, "/hot" + claim, true, null));
            resetBeforeBody();
            evidence.put("resetAfter202", true);
            for (var user : List.of(concurrent, disconnected)) {
                var pending = call(user, lookup, false, null);
                assertThat(pending.status()).isEqualTo(200);
                assertThat(pending.body().path("data").path("claimId").asString())
                        .isEqualTo(id(user));
                assertThat(pending.body().path("data").path("status").asString())
                        .isEqualTo("QUEUED");
            }
            assertThat(call(stranger, lookup, false, null).status()).isEqualTo(404);
            receipt(disconnected, call(disconnected, "/hot" + claim, true, null));
            evidence.put("pending", checkState(2, false));
            System.out.println("P3 interrupting workers before commit");
            evidence.put("blockedTransactions", interruptBeforeCommit());
        } finally {
            peers.resumePausedWorkers();
        }
        evidence.put("rolledBack", checkState(2, false));
        peers.startWorkers();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (count("SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=? AND status='DONE'") < 2
                && System.nanoTime() < deadline) Thread.sleep(50);
        evidence.put("afterRestart", checkState(2, true));
        var decisions = driver.decisionsFor(campaign);
        for (var user : List.of(concurrent, disconnected))
            verifyDetail(call(user, lookup, false, null), decision(decisions, user));

        System.out.println("P3 interrupting workers after commit and evicting owned results");
        peers.killWorkers();
        checkState(2, true);
        var refillMs = new LinkedHashMap<String, Long>();
        for (var user : List.of(concurrent, disconnected)) {
            var decision = decision(decisions, user);
            String ticket =
                    user == concurrent
                            ? originalTicket
                            : receipt(user, call(user, "/hot" + claim, true, null));
            String path = "/hot/api/me/claims/" + id(user);
            String key = "vf:claim:status:v1:" + user.id() + ":" + id(user);
            verifyDetail(call(user, path + "?includeVoucher=true", false, ticket), decision);
            assertThat(terminal(key)).as("terminal cache before eviction").isTrue();
            assertThat(driver.redis.delete(key)).isTrue();
            assertThat(driver.redis.hasKey(key)).isFalse();
            var route = user == concurrent ? "/wait" : "";
            long start = System.nanoTime();
            verifyDetail(
                    call(user, path + route + "?includeVoucher=true", false, ticket), decision);
            refillMs.put(
                    user == concurrent ? "wait" : "status",
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
            assertThat(terminal(key)).as("terminal cache rebuilt from SQL").isTrue();
            assertThat(call(stranger, path + "/wait?includeVoucher=true", false, ticket).status())
                    .isEqualTo(404);
        }
        evidence.put("cacheRefills", refillMs.size());
        evidence.put("refillMs", refillMs);
        peers.startWorkers();
        evidence.put("restarts", 2);
        for (var user : List.of(concurrent, disconnected)) {
            String ticket = receipt(user, call(user, "/hot" + claim, true, null));
            var decision = decision(decisions, user);
            verifyDetail(call(user, lookup, false, null), decision);
            verifyDetail(
                    call(
                            user,
                            "/hot/api/me/claims/" + id(user) + "/wait?includeVoucher=true",
                            false,
                            ticket),
                    decision);
        }
        evidence.put("committed", checkState(2, true));
        evidence.put("verified", true);
        System.out.println("P3 verified pending, rollback, replay, ownership and inventory");
        return evidence;
    }

    private String id(Account user) {
        return ClaimCommand.idFor(campaign, user.id()).toString();
    }

    private boolean terminal(String key) {
        var value = driver.redis.opsForValue().get(key);
        return value != null && value.startsWith("2");
    }

    private Decision decision(List<Decision> decisions, Account owner) {
        var row = decisions.stream().filter(d -> d.user() == owner.id()).findFirst().orElseThrow();
        assertThat(row.claimId()).isEqualTo(id(owner));
        assertThat(row.usableAndOwned()).isTrue();
        return row;
    }

    private void verifyDetail(Response response, Decision decision) {
        assertThat(
                        QueuedClaimLoadCheck.InboxReceiptRecovery.verify(
                                response, decision, campaign, System.currentTimeMillis()))
                .isEqualTo("DETAIL_VERIFIED");
    }

    private Response call(Account user, String path, boolean post, String ticket) throws Exception {
        Map<String, String> headers = ticket == null ? Map.of() : Map.of("X-Claim-Ticket", ticket);
        var request = driver.request(peers.gatewayPort(), user, path, post ? "" : null, headers);
        var response = driver.http.send(request, HttpResponse.BodyHandlers.ofString());
        String route =
                path.startsWith("/hot/") ? "hot" : path.equals(lookup) ? "recovery" : "normal";
        assertThat(response.headers().firstValue("X-VF-Route")).contains(route);
        return new Response(
                response.statusCode(), driver.json.readTree(response.body()), 0, System.nanoTime());
    }

    private String receipt(Account user, Response response) {
        assertThat(response.status()).as("confirmed replay").isEqualTo(202);
        var data = response.body().path("data");
        assertThat(data.path("claimId").asString()).isEqualTo(id(user));
        assertThat(data.path("statusUrl").asString()).isEqualTo("/hot/api/me/claims/" + id(user));
        var ticket = data.path("ticket").asString("");
        assertThat(!ticket.isBlank()).as("signed receipt").isTrue();
        return ticket;
    }

    private Map<Integer, Integer> submitTogether(boolean confirmed) throws Exception {
        var ready = new CountDownLatch(CONCURRENCY);
        var start = new CountDownLatch(1);
        var counts = new TreeMap<Integer, Integer>();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var tasks =
                    IntStream.range(0, CONCURRENCY)
                            .mapToObj(
                                    i ->
                                            pool.submit(
                                                    () -> {
                                                        ready.countDown();
                                                        if (!start.await(5, TimeUnit.SECONDS))
                                                            throw new IllegalStateException(
                                                                    "Barrier timeout");
                                                        // Once committed, both the old URL and the
                                                        // explicit hot URL must return the original
                                                        // ID.
                                                        String path =
                                                                confirmed && i % 2 == 0
                                                                        ? claim
                                                                        : "/hot" + claim;
                                                        return call(concurrent, path, true, null);
                                                    }))
                            .toList();
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            for (var task : tasks) {
                var reply = task.get(15, TimeUnit.SECONDS);
                counts.merge(reply.status(), 1, Integer::sum);
                if (reply.status() == 202 || confirmed) receipt(concurrent, reply);
                else if (reply.status() == 503)
                    assertThat(reply.body().path("code").asString()).isEqualTo("RESULT_UNKNOWN");
                else assertThat(reply.status()).isEqualTo(429);
            }
        }
        return counts;
    }

    // Read the HTTP status line only. Verify the commit on a separate SQL connection before RST.
    private void resetBeforeBody() throws Exception {
        try (var socket = new Socket("127.0.0.1", peers.gatewayPort())) {
            socket.setSoTimeout(8000);
            socket.setSoLinger(true, 0);
            String request =
                    "POST /hot"
                            + claim
                            + " HTTP/1.1\r\nHost: 127.0.0.1\r\nCookie: "
                            + disconnected.cookie()
                            + "\r\nX-CSRF-TOKEN: "
                            + disconnected.csrf()
                            + "\r\nContent-Type: application/json\r\nContent-Length: 0\r\n\r\n";
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            var status = new StringBuilder();
            var in = socket.getInputStream();
            for (int b; (b = in.read()) >= 0 && b != '\n' && status.length() < 120; )
                status.append((char) b);
            assertThat(status.toString()).startsWith("HTTP/1.1 202 ");
            checkState(2, false);
        }
    }

    private int interruptBeforeCommit() throws Exception {
        try (var connection = jdbc.getDataSource().getConnection()) {
            connection.setAutoCommit(false);
            try (var lock =
                    connection.prepareStatement(
                            """
                    SELECT slot_id FROM claim_inbox_slots
                    WHERE campaign_id=? AND occupied=TRUE FOR UPDATE
                    """)) {
                lock.setLong(1, campaign);
                try (var slots = lock.executeQuery()) {
                    int n = 0;
                    while (slots.next()) n++;
                    assertThat(n).isEqualTo(2);
                }
                peers.resumePausedWorkers();
                int blocked = awaitSlotWait(connection);
                peers.killWorkers();
                return blocked;
            } finally {
                connection.rollback();
            }
        }
    }

    private static int awaitSlotWait(Connection connection) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        try (var waiters =
                connection.prepareStatement(
                        """
                SELECT COUNT(DISTINCT w.REQUESTING_THREAD_ID)
                FROM performance_schema.data_lock_waits w
                JOIN performance_schema.threads t ON t.THREAD_ID=w.BLOCKING_THREAD_ID
                JOIN performance_schema.data_locks l ON l.ENGINE_LOCK_ID=w.BLOCKING_ENGINE_LOCK_ID
                WHERE t.PROCESSLIST_ID=CONNECTION_ID() AND l.OBJECT_SCHEMA=DATABASE()
                  AND l.OBJECT_NAME='claim_inbox_slots'
                """)) {
            do {
                try (var rows = waiters.executeQuery()) {
                    rows.next();
                    int count = rows.getInt(1);
                    if (count > 0) return count;
                }
                Thread.sleep(10);
            } while (System.nanoTime() < deadline);
        }
        throw new AssertionError("Worker never blocked on the isolated slot release");
    }

    private int count(String query) {
        return jdbc.queryForObject(query, Integer.class, campaign);
    }

    private record State(
            int inbox,
            int pending,
            int occupied,
            int decisions,
            int orders,
            int vouchers,
            int ledger) {}

    private State checkState(int owners, boolean done) {
        int issued = done ? owners : 0;
        int pending = owners - issued;
        var state =
                new State(
                        count("SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=?"),
                        count(
                                "SELECT COUNT(*) FROM claim_inbox WHERE campaign_id=? AND status='PENDING'"),
                        count(
                                "SELECT COUNT(*) FROM claim_inbox_slots WHERE campaign_id=? AND occupied=1"),
                        count("SELECT COUNT(*) FROM claim_results WHERE campaign_id=?"),
                        count("SELECT COUNT(*) FROM fulfillment_orders WHERE campaign_id=?"),
                        count("SELECT COUNT(*) FROM user_vouchers WHERE campaign_id=?"),
                        count("SELECT COUNT(*) FROM stock_ledger WHERE campaign_id=?"));
        assertThat(state)
                .isEqualTo(new State(owners, pending, pending, issued, issued, issued, issued));
        for (var owner : List.of(concurrent, disconnected).subList(0, owners)) {
            assertThat(
                            jdbc.queryForObject(
                                    """
                    SELECT COUNT(*) FROM claim_inbox i JOIN claim_inbox_slots s
                      ON s.campaign_id=i.campaign_id AND s.slot_id=i.slot_id
                    WHERE i.campaign_id=? AND i.user_id=? AND i.claim_id=? AND i.status=? AND s.occupied=?
                    """,
                                    Integer.class,
                                    campaign,
                                    owner.id(),
                                    id(owner),
                                    done ? "DONE" : "PENDING",
                                    !done))
                    .isOne();
        }
        assertThat(
                        count(
                                """
                SELECT COUNT(*) FROM claim_inbox i JOIN claim_results r
                  ON r.claim_id=i.claim_id AND r.user_id=i.user_id AND r.campaign_id=i.campaign_id
                JOIN stock_ledger l ON l.order_id=r.order_id AND l.campaign_id=i.campaign_id
                WHERE i.campaign_id=? AND l.entry_type='LOCAL_ISSUE' AND l.delta_issued=1
                """))
                .isEqualTo(issued);
        return state;
    }
}
