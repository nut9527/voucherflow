package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.fulfillment.FulfillmentProperties;
import com.example.voucherflow.fulfillment.FulfillmentWorker;
import com.example.voucherflow.fulfillment.supplier.SupplierProtocol;
import com.example.voucherflow.identity.LoginPrincipal;
import com.example.voucherflow.identity.model.Role;
import com.example.voucherflow.issuance.ClaimService;
import com.example.voucherflow.queue.ClaimCommand;
import com.example.voucherflow.queue.ClaimDecisions;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.example.voucherflow.support.SessionApi;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.zaxxer.hikari.HikariDataSource;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.ObjectMapper;

/** 慢受理、查单 429、积压回调和恢复时的新单。供应商 HTTP 服务使用独立 MySQL 记录原始请求。 */
@Testcontainers
@TestPropertySource(
        properties = {
            "voucherflow.fulfillment.enabled=true",
            "voucherflow.fulfillment.worker-enabled=false",
            "voucherflow.fulfillment.api-token=isolated-test-supplier-api-only",
            "voucherflow.fulfillment.callback-secret=isolated-test-supplier-callback-only",
            "voucherflow.fulfillment.max-attempts=2",
            "voucherflow.fulfillment.poll-ms=3600000",
            "voucherflow.fulfillment.maintenance-ms=3600000",
            "voucherflow.messaging.counter-route-enabled=true"
        })
class SupplierBacklogCheck extends MySqlIntegrationTest {
    private static final int OLD = 4;
    private static final int FRESH = 20;
    private static final Path OUTPUT = Path.of("target", "supplier-backlog");

    @Container
    static final MySQLContainer SUPPLIER =
            new MySQLContainer(
                            DockerImageName.parse(
                                    "mysql@sha256:a81d043930e51745522bd5c430961cf8286f0a23f0a9a2a6e0108f7ea71b0902"))
                    .withDatabaseName("isolated_supplier")
                    .withCommand("--default-time-zone=+00:00", "--character-set-server=utf8mb4");

    @Autowired FulfillmentWorker worker;
    @Autowired FulfillmentProperties settings;
    @Autowired ClaimService direct;
    @Autowired ClaimDecisions decisions;
    @Autowired ObjectMapper json;

    private record Submission(
            String customer,
            long campaign,
            String entry,
            String claimId,
            long orderId,
            Instant completedAt) {}

    private record Terminal(
            String requestNo,
            String productCode,
            String subjectRef,
            String status,
            String voucher) {
        @Override
        public String toString() {
            return productCode + " " + requestNo + " " + status;
        }
    }

    @Test
    @Timeout(120)
    void recoverBothEntryPathsAgainstIndependentSupplierOrders() throws Exception {
        Files.createDirectories(OUTPUT);
        var admin = new SessionApi("http://127.0.0.1:" + port, "admin-demo", "test-only-Admin-123");
        String previous = settings.getBaseUrl();
        try (var remote = new Supplier();
                var http = HttpClient.newHttpClient()) {
            settings.setBaseUrl(remote.url());
            settings.setWorkerEnabled(true);
            var report = new LinkedHashMap<String, Object>();
            for (String mode : List.of("DIRECT", "QUEUED")) {
                report.put(mode, exercise(admin, remote, http, mode));
            }
            Files.writeString(OUTPUT.resolve("result.json"), json.writeValueAsString(report));
        } finally {
            settings.setWorkerEnabled(false);
            settings.setBaseUrl(previous);
        }
    }

    private Map<String, Object> exercise(
            SessionApi admin, Supplier supplier, HttpClient http, String mode) throws Exception {
        long campaign = publish(admin, mode);
        List<Submission> plan = new ArrayList<>();
        supplier.slow = true;
        for (int i = 0; i < OLD; i++) plan.add(submit(campaign, mode, i));
        // 不改任务状态或重试时钟。真实的首次受理、退避和一次查单共同耗尽两次尝试。
        runUntil(() -> count(campaign, "job_state='PAUSED'") == OLD);
        var report = new LinkedHashMap<String, Object>();
        report.put("paused", count(campaign, "job_state='PAUSED'"));
        report.put(
                "oldestReservedMs",
                jdbc.queryForObject(
                        """
                SELECT MAX(TIMESTAMPDIFF(MICROSECOND, created_at, UTC_TIMESTAMP(3))) DIV 1000
                FROM fulfillment_orders WHERE campaign_id=? AND status IN ('PENDING','UNKNOWN')
                """,
                        Long.class,
                        campaign));
        int throttled =
                supplier.db.queryForObject(
                        "SELECT SUM(queries) FROM requests WHERE product_code=?",
                        Integer.class,
                        mode);
        assertThat(throttled).isEqualTo(OLD);
        report.put("query429", throttled);
        assertThat(
                        jdbc.queryForObject(
                                "SELECT reserved_stock FROM campaign_stock_totals WHERE campaign_id=?",
                                Integer.class,
                                campaign))
                .isEqualTo(OLD);
        assertThat(
                        jdbc.queryForObject(
                                "SELECT COUNT(*) FROM stock_ledger WHERE campaign_id=? AND entry_type<>'RESERVE'",
                                Integer.class,
                                campaign))
                .isZero();

        // 模拟供应商异步完成，回调重复投递仍只存一份。通过 HTTP 验签并暂缓本地应用。
        supplier.completePrevious(mode);
        for (var row : supplier.results(mode)) {
            callback(http, row);
            callback(http, row);
        }
        int pending =
                jdbc.queryForObject(
                        """
                SELECT COUNT(*) FROM supplier_receipts r JOIN fulfillment_orders o ON o.id=r.order_id
                WHERE o.campaign_id=? AND r.source='CALLBACK' AND r.apply_state='PENDING'
                """,
                        Integer.class,
                        campaign);
        assertThat(pending).isEqualTo(OLD);
        report.put("pendingCallbacks", pending);
        assertThat(count(campaign, "job_state='PAUSED'")).isEqualTo(OLD);

        supplier.slow = false;
        long start = System.nanoTime();
        plan.add(submit(campaign, mode, OLD));
        report.put("newOrderAcceptedMs", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
        worker.tick();
        worker.maintain();
        assertThat(count(campaign, "job_state='PAUSED'")).isZero();
        assertThat(
                        jdbc.queryForObject(
                                """
                SELECT COUNT(*) FROM supplier_receipts r JOIN fulfillment_orders o ON o.id=r.order_id
                WHERE o.campaign_id=? AND r.source='CALLBACK' AND r.apply_state='APPLIED' AND o.job_state='DONE'
                """,
                                Integer.class,
                                campaign))
                .isEqualTo(OLD);
        report.put("backlogDrainedMs", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
        for (var old : plan.subList(0, OLD)) {
            var order = admin.call("GET", "/api/admin/fulfillments/" + old.orderId(), null, 200);
            assertThat(order.path("orderId").asLong()).isEqualTo(old.orderId());
            assertThat(order.path("campaignId").asLong()).isEqualTo(campaign);
            String status = order.path("fulfillmentStatus").asString();
            assertThat(status).isIn("FULFILLED", "FAILED");
            if (old.claimId() != null) {
                var trace = admin.call("GET", "/api/admin/claims/" + old.claimId(), null, 200);
                assertThat(trace.path("orderId").asLong()).isEqualTo(old.orderId());
                assertThat(trace.path("status").asString()).isEqualTo(status);
            }
        }
        report.put("oldOrdersReadableMs", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
        for (int i = OLD + 1; i < OLD + FRESH; i++) {
            plan.add(submit(campaign, mode, i));
            worker.tick();
        }
        Files.writeString(OUTPUT.resolve(mode + "-clients.json"), json.writeValueAsString(plan));
        runUntil(() -> count(campaign, "job_state='DONE'") == OLD + FRESH);
        var delays =
                jdbc.queryForList(
                        """
                SELECT TIMESTAMPDIFF(MICROSECOND,r.observed_at,r.applied_at) DIV 1000 AS lag_ms
                FROM supplier_receipts r JOIN fulfillment_orders o ON o.id=r.order_id
                WHERE o.campaign_id=? AND r.source='CALLBACK' ORDER BY lag_ms
                """,
                        Long.class,
                        campaign);
        var issue =
                jdbc.queryForList(
                        """
                SELECT TIMESTAMPDIFF(MICROSECOND,o.created_at,o.completed_at) DIV 1000 AS elapsed_ms
                FROM fulfillment_orders o JOIN supplier_receipts r ON r.id=o.last_accepted_receipt_id
                WHERE o.campaign_id=? AND r.source='WORKER' AND o.status='FULFILLED' ORDER BY elapsed_ms
                """,
                        Long.class,
                        campaign);
        assertThat(delays).hasSize(OLD).allMatch(ms -> ms >= 0);
        assertThat(issue).hasSize(FRESH).allMatch(ms -> ms >= 0);
        report.put("callbackLagMs", delays);
        report.put("freshIssued", issue.size());
        report.put("freshIssueP95Ms", issue.get((int) Math.ceil(issue.size() * 0.95) - 1));
        verifyBothLedgers(admin, supplier, campaign, mode, plan);
        report.put("confirmed", count(campaign, "status='FULFILLED'"));
        report.put("released", count(campaign, "status='FAILED'"));
        report.put("balancedMs", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
        return report;
    }

    private void verifyBothLedgers(
            SessionApi admin, Supplier supplier, long campaign, String mode, List<Submission> plan)
            throws Exception {
        assertThat(
                        jdbc.queryForList(
                                "SELECT id FROM fulfillment_orders WHERE campaign_id=?",
                                Long.class,
                                campaign))
                .containsExactlyInAnyOrderElementsOf(
                        plan.stream().map(Submission::orderId).toList());
        if (mode.equals("QUEUED")) {
            assertThat(
                            jdbc.queryForList(
                                    "SELECT claim_id FROM claim_results WHERE campaign_id=?",
                                    String.class,
                                    campaign))
                    .containsExactlyInAnyOrderElementsOf(
                            plan.stream().map(Submission::claimId).toList());
        }
        assertThat(count(campaign, "status='FULFILLED'")).isEqualTo(FRESH + OLD / 2);
        assertThat(count(campaign, "status='FAILED'")).isEqualTo(OLD / 2);
        var external = supplier.results(mode);
        assertThat(external).hasSize(plan.size());
        assertThat(
                        supplier.db.queryForObject(
                                """
                SELECT COUNT(*) FROM requests
                WHERE product_code=? AND (issues<>1 OR queries<>expected_queries)
                """,
                                Integer.class,
                                mode))
                .isZero();
        // 每个原请求号在两库一一对应，且每笔只允许一个终态流水。失败必须有明确拒绝证据。
        var actual =
                jdbc.query(
                        """
                SELECT o.request_no,o.product_code,o.subject_ref,r.status,v.supplier_voucher_ref
                FROM fulfillment_orders o
                JOIN supplier_receipts r ON r.order_id=o.id AND r.id=o.last_accepted_receipt_id
                    AND r.request_no=o.request_no AND r.apply_state='APPLIED'
                JOIN stock_ledger l ON l.terminal_order_id=o.id AND l.source_receipt_id=r.id
                LEFT JOIN user_vouchers v ON v.order_id=o.id
                WHERE o.campaign_id=? AND (
                    (o.status='FULFILLED' AND l.entry_type='CONFIRM' AND r.status='SUCCEEDED'
                        AND v.supplier_voucher_ref=r.voucher_ref)
                    OR (o.status='FAILED' AND l.entry_type='RELEASE' AND r.status='REJECTED' AND v.id IS NULL))
                """,
                        (r, n) ->
                                new Terminal(
                                        r.getString(1),
                                        r.getString(2),
                                        r.getString(3),
                                        r.getString(4),
                                        r.getString(5)),
                        campaign);
        assertThat(actual).containsExactlyInAnyOrderElementsOf(external);
        assertThat(
                        admin.call(
                                        "GET",
                                        "/api/admin/campaigns/" + campaign + "/stats/diagnostics",
                                        null,
                                        200)
                                .path("consistent")
                                .asBoolean())
                .isTrue();
    }

    private long publish(SessionApi admin, String mode) throws Exception {
        var now = Instant.now();
        var request =
                Map.ofEntries(
                        Map.entry("name", "Backlog " + mode),
                        Map.entry("totalStock", OLD + FRESH),
                        Map.entry("storeId", testStoreId()),
                        Map.entry("claimMode", mode),
                        Map.entry("fulfillmentMode", "SUPPLIER"),
                        Map.entry("supplierId", "simulator"),
                        Map.entry("productCode", mode),
                        Map.entry("contractVersion", "v1"),
                        Map.entry("redeemableItem", "Coffee"),
                        Map.entry("usageRules", "In store"),
                        Map.entry("startAt", now.minusSeconds(30).toString()),
                        Map.entry("endAt", now.plusSeconds(1800).toString()),
                        Map.entry("redeemEndAt", now.plusSeconds(3600).toString()));
        long id = admin.call("POST", "/api/admin/campaigns", request, 201).path("id").asLong();
        admin.call("POST", "/api/admin/campaigns/" + id + "/publish", null, 200);
        return id;
    }

    // 排队路径从正式消费者的决定事务开始。Broker ACK 和投递在 BrokerRecoveryCheck 单独核对。
    private Submission submit(long campaign, String mode, int index) {
        String name = "backlog-" + UUID.randomUUID();
        jdbc.update(
                "INSERT INTO users(username,password_hash,role) VALUES (?,'unused','USER')", name);
        long user = jdbc.queryForObject("SELECT id FROM users WHERE username=?", Long.class, name);
        String alias = "customer-" + index;
        if (mode.equals("QUEUED")) {
            var command = new ClaimCommand(campaign, user, Instant.now());
            decisions.process(command);
            var accepted = decisions.find(command.claimId(), user).orElseThrow();
            assertThat(accepted.status()).isEqualTo("PROCESSING");
            return new Submission(
                    alias,
                    campaign,
                    "CONSUMER",
                    accepted.claimId(),
                    Long.parseLong(accepted.orderId()),
                    Instant.now());
        }
        var previous = SecurityContextHolder.getContext();
        var context = SecurityContextHolder.createEmptyContext();
        var principal = new LoginPrincipal(user, name, Role.USER, null);
        context.setAuthentication(
                UsernamePasswordAuthenticationToken.authenticated(
                        principal, null, principal.getAuthorities()));
        SecurityContextHolder.setContext(context);
        try {
            var accepted = direct.claim(campaign);
            assertThat(accepted.fulfillmentStatus().name()).isEqualTo("PENDING");
            return new Submission(
                    alias,
                    campaign,
                    "DIRECT",
                    null,
                    Long.parseLong(accepted.orderId()),
                    Instant.now());
        } finally {
            SecurityContextHolder.setContext(previous);
        }
    }

    private void callback(HttpClient client, Terminal row) throws Exception {
        var callback =
                new SupplierProtocol.Callback(
                        row.requestNo(),
                        row.requestNo(),
                        row.productCode(),
                        row.subjectRef(),
                        row.status(),
                        2L,
                        row.voucher());
        byte[] bytes = json.writeValueAsBytes(callback);
        String timestamp = Long.toString(Instant.now().getEpochSecond());
        var request =
                HttpRequest.newBuilder(
                                URI.create("http://127.0.0.1:" + port + "/api/supplier/callbacks"))
                        .header("Content-Type", "application/json")
                        .header("X-Supplier-Timestamp", timestamp)
                        .header(
                                "X-Supplier-Signature",
                                SupplierProtocol.sign(
                                        settings.getCallbackSecret(), timestamp, bytes))
                        .timeout(Duration.ofSeconds(5))
                        .POST(HttpRequest.BodyPublishers.ofByteArray(bytes))
                        .build();
        assertThat(client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode())
                .isEqualTo(200);
    }

    private int count(long campaign, String condition) {
        return jdbc.queryForObject(
                "SELECT COUNT(*) FROM fulfillment_orders WHERE campaign_id=? AND " + condition,
                Integer.class,
                campaign);
    }

    private void runUntil(BooleanSupplier done) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(22).toNanos();
        while (!done.getAsBoolean()) {
            if (System.nanoTime() >= deadline)
                throw new AssertionError("Supplier work did not converge");
            worker.tick();
            Thread.sleep(50);
        }
    }

    private final class Supplier implements AutoCloseable {
        private final HikariDataSource source = new HikariDataSource();
        private final JdbcTemplate db;
        private final HttpServer server;
        private final java.util.concurrent.ExecutorService requests =
                Executors.newFixedThreadPool(4);
        private volatile boolean slow;

        Supplier() throws IOException {
            source.setJdbcUrl(SUPPLIER.getJdbcUrl());
            source.setUsername(SUPPLIER.getUsername());
            source.setPassword(SUPPLIER.getPassword());
            source.setMaximumPoolSize(4);
            db = new JdbcTemplate(source);
            db.execute(
                    """
                    CREATE TABLE requests(
                      request_no CHAR(36) PRIMARY KEY, product_code VARCHAR(128), subject_ref VARCHAR(128),
                      status VARCHAR(16), voucher_ref VARCHAR(128), issues INT DEFAULT 1,
                      queries INT DEFAULT 0, expected_queries INT)
                    """);
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setExecutor(requests);
            server.createContext("/supplier/fulfillments", this::respond);
            server.start();
        }

        String url() {
            return "http://127.0.0.1:" + server.getAddress().getPort();
        }

        private void respond(HttpExchange exchange) throws IOException {
            try (exchange) {
                if ("GET".equals(exchange.getRequestMethod())) {
                    String id =
                            exchange.getRequestURI()
                                    .getPath()
                                    .substring("/supplier/fulfillments/".length());
                    db.update("UPDATE requests SET queries=queries+1 WHERE request_no=?", id);
                    exchange.sendResponseHeaders(429, -1);
                    return;
                }
                var req =
                        json.readValue(
                                exchange.getRequestBody().readAllBytes(),
                                SupplierProtocol.IssueRequest.class);
                boolean deferred = slow;
                var result =
                        new SupplierProtocol.Result(
                                req.requestNo(),
                                req.productCode(),
                                req.subjectRef(),
                                deferred ? "ACCEPTED" : "SUCCEEDED",
                                1L,
                                deferred ? null : "ref-" + req.requestNo());
                db.update(
                        """
                        INSERT INTO requests(request_no,product_code,subject_ref,status,voucher_ref,expected_queries)
                        VALUES (?,?,?,?,?,?) ON DUPLICATE KEY UPDATE issues=issues+1
                        """,
                        result.requestNo(),
                        result.productCode(),
                        result.subjectRef(),
                        result.status(),
                        result.voucherRef(),
                        deferred ? 1 : 0);
                if (deferred) Thread.sleep(150);
                byte[] bytes = json.writeValueAsBytes(result);
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        void completePrevious(String mode) {
            var rows = results(mode);
            assertThat(rows).hasSize(OLD);
            for (int i = 0; i < rows.size(); i++) {
                String id = rows.get(i).requestNo();
                boolean issued = i % 2 == 0;
                assertThat(
                                db.update(
                                        """
                        UPDATE requests SET status=?, voucher_ref=? WHERE request_no=? AND status='ACCEPTED'
                        """,
                                        issued ? "SUCCEEDED" : "REJECTED",
                                        issued ? "ref-" + id : null,
                                        id))
                        .isOne();
            }
        }

        List<Terminal> results(String mode) {
            return db.query(
                    """
                    SELECT request_no,product_code,subject_ref,status,voucher_ref
                    FROM requests WHERE product_code=? ORDER BY request_no
                    """,
                    (r, n) ->
                            new Terminal(
                                    r.getString(1),
                                    r.getString(2),
                                    r.getString(3),
                                    r.getString(4),
                                    r.getString(5)),
                    mode);
        }

        @Override
        public void close() {
            server.stop(0);
            requests.shutdownNow();
            source.close();
        }
    }
}
