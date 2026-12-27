package com.example.voucherflow.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.voucherflow.campaign.CampaignDtos;
import com.example.voucherflow.campaign.CampaignService;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.fulfillment.FulfillmentFinalizer;
import com.example.voucherflow.fulfillment.FulfillmentProperties;
import com.example.voucherflow.fulfillment.FulfillmentWorker;
import com.example.voucherflow.fulfillment.SupplierEvidenceService;
import com.example.voucherflow.fulfillment.SupplierStore;
import com.example.voucherflow.fulfillment.supplier.SupplierProtocol;
import com.example.voucherflow.fulfillment.supplier.SupplierProtocol.Result;
import com.example.voucherflow.identity.LoginPrincipal;
import com.example.voucherflow.identity.model.Role;
import com.example.voucherflow.issuance.ClaimService;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.example.voucherflow.support.SessionApi;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.context.TestPropertySource;
import tools.jackson.databind.ObjectMapper;

/** 显式对照实验。两版使用同一份独立标注、真实本地订单和可注入错号及断页的供应商 HTTP 夹具。 */
@TestPropertySource(
        properties = {
            "voucherflow.fulfillment.enabled=true",
            "voucherflow.fulfillment.worker-enabled=false",
            "voucherflow.fulfillment.api-token=statement-test-only-api-token",
            "voucherflow.fulfillment.callback-secret=statement-test-only-callback-secret",
            "voucherflow.fulfillment.poll-ms=3600000",
            "voucherflow.fulfillment.maintenance-ms=3600000",
            "voucherflow.reconciliation.interval-ms=3600000",
            "voucherflow.reconciliation.statement-grace-ms=0",
            "voucherflow.reconciliation.statement-page-size=3"
        })
class SupplierStatementCheck extends MySqlIntegrationTest {
    private enum Label {
        LOCAL_ONLY,
        REMOTE_ONLY,
        DUPLICATE,
        TERMINAL_CONFLICT,
        VOUCHER_MISMATCH,
        LATE_SUCCESS,
        NORMAL
    }

    private static final String ROOT = "/api/admin/reconciliation/statements";
    private static final boolean BASELINE = Boolean.getBoolean("vf.statement.baseline");
    private final Map<String, Label> labels = new LinkedHashMap<>();
    private final Map<String, Result> live = new LinkedHashMap<>();
    private final List<Result> rows = new ArrayList<>();
    private final AtomicBoolean interruptSecondPage = new AtomicBoolean(true);
    private final AtomicInteger pages = new AtomicInteger();
    private final AtomicInteger lookups = new AtomicInteger();
    private final AtomicInteger issues = new AtomicInteger();
    private volatile String wrongAnswer;
    @Autowired CampaignService campaigns;
    @Autowired ClaimService claims;
    @Autowired SupplierStore orders;
    @Autowired SupplierEvidenceService evidence;
    @Autowired FulfillmentFinalizer finalizer;
    @Autowired FulfillmentProperties properties;
    @Autowired FulfillmentWorker fulfillment;
    @Autowired LocalReconciliationService local;
    @Autowired ReconciliationWorker worker;
    @Autowired ReconciliationStore scans;
    @Autowired ObjectMapper json;

    @Value("${voucherflow.demo-users.admin-password}")
    String password;

    @Test
    @Timeout(100)
    void compareOnLabelledPanel() throws Exception {
        var directory = Files.createDirectories(Path.of("target/supplier-statement"));
        String previous = properties.getBaseUrl();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        try {
            long campaign = seed();
            // 期望值在任何扫描之前落盘。对外报告只用样本序号，不输出请求号或券凭证。
            Files.writeString(directory.resolve("labels.json"), json.writeValueAsString(labels));
            var before = local.inspect(campaign);
            assertThat(before.consistent()).isTrue();
            var snapshot = orderSnapshot(campaign);
            server.createContext("/supplier/", this::respond);
            server.start();
            properties.setBaseUrl("http://127.0.0.1:" + server.getAddress().getPort());
            var results = new LinkedHashMap<String, Object>();
            results.put("baseline", BASELINE);
            results.put("localOrders", snapshot.size());
            results.put("statementRows", rows.size());
            results.put("remoteRequests", live.size());
            var observed = BASELINE ? oldScan(campaign) : statementScan(results);
            results.put("lookupsDuringScan", lookups.get());
            assess(observed, results);
            var after = local.inspect(campaign);
            assertThat(after.consistent()).isTrue();
            assertThat(orderSnapshot(campaign)).isEqualTo(snapshot);
            assertThat(after.voucherCount()).isEqualTo(before.voucherCount());
            assertThat(after.releaseCount()).isEqualTo(before.releaseCount());
            assertThat(after.reservedStock()).isEqualTo(before.reservedStock());
            results.put("newVouchers", after.voucherCount() - before.voucherCount());
            results.put("newReleases", after.releaseCount() - before.releaseCount());
            results.put("reservedAfterScan", after.reservedStock());
            results.put(
                    "repairCommands",
                    jdbc.queryForObject("SELECT COUNT(*) FROM repair_commands", Integer.class));
            assertThat(results.get("repairCommands")).isEqualTo(0);
            wrongNumber(campaign, results);
            assertThat(issues.get()).isZero();
            results.put("issueCalls", issues.get());
            Files.writeString(
                    directory.resolve("result.json"),
                    json.writerWithDefaultPrettyPrinter().writeValueAsString(results));
        } finally {
            properties.setWorkerEnabled(false);
            properties.setBaseUrl(previous);
            SecurityContextHolder.clearContext();
            server.stop(0);
        }
    }

    private long seed() {
        login("admin-demo", Role.ADMIN);
        var now = Instant.now();
        var draft =
                new CampaignDtos.DraftRequest(
                        "对账标注",
                        "",
                        30,
                        now.minusSeconds(600),
                        now.plusSeconds(600),
                        now.plusSeconds(1200),
                        FulfillmentMode.SUPPLIER,
                        "simulator",
                        "coffee",
                        "v1",
                        testStoreId(),
                        "饮品",
                        "到店兑换",
                        ClaimMode.DIRECT);
        long campaign = Long.parseLong(campaigns.create(draft).id());
        campaigns.publish(campaign);
        for (var label : Label.values()) {
            for (int i = 0; i < (label == Label.NORMAL ? 4 : 2); i++) {
                Result remote;
                if (label == Label.REMOTE_ONLY) {
                    remote = new Result(uuid(), "coffee", uuid(), "SUCCEEDED", 2L, uuid());
                    labels.put(remote.requestNo(), label);
                } else {
                    String name = "panel-" + labels.size();
                    jdbc.update(
                            "INSERT INTO users(username,password_hash,role) VALUES(?,'unused','USER')",
                            name);
                    login(name, Role.USER);
                    var order = orders.find(Long.parseLong(claims.claim(campaign).orderId()));
                    labels.put(order.requestNo(), label);
                    if (label == Label.LOCAL_ONLY) continue;
                    boolean rejected =
                            (label == Label.NORMAL || label == Label.TERMINAL_CONFLICT)
                                    && i % 2 == 1;
                    remote = terminal(order, rejected);
                    if (label != Label.LATE_SUCCESS) {
                        var accepted =
                                switch (label) {
                                    case VOUCHER_MISMATCH -> terminal(order, false);
                                    case TERMINAL_CONFLICT -> terminal(order, !rejected);
                                    default -> remote;
                                };
                        finalizer.applyReceipt(
                                evidence.record(
                                        order.id(), "panel:" + uuid(), "CALLBACK", null, accepted));
                    }
                }
                live.put(remote.requestNo(), remote);
                rows.add(remote);
                if (label == Label.DUPLICATE) rows.add(remote);
            }
        }
        rows.sort(Comparator.comparing(Result::requestNo));
        jdbc.update(
                "UPDATE fulfillment_orders SET created_at=UTC_TIMESTAMP(3)-INTERVAL 1 MINUTE WHERE campaign_id=?",
                campaign);
        SecurityContextHolder.clearContext();
        return campaign;
    }

    private static Result terminal(SupplierStore.Order order, boolean rejected) {
        return new Result(
                order.requestNo(),
                order.productCode(),
                order.subjectRef(),
                rejected ? "REJECTED" : "SUCCEEDED",
                2L,
                rejected ? null : uuid());
    }

    private static String uuid() {
        return UUID.randomUUID().toString();
    }

    private void login(String name, Role role) {
        long id = jdbc.queryForObject("SELECT id FROM users WHERE username=?", Long.class, name);
        var principal = new LoginPrincipal(id, name, role, "unused");
        SecurityContextHolder.getContext()
                .setAuthentication(
                        new UsernamePasswordAuthenticationToken(
                                principal, null, principal.getAuthorities()));
    }

    private List<Map<String, Object>> orderSnapshot(long campaign) {
        return jdbc.queryForList(
                """
                SELECT id, status, revision, job_state, last_accepted_receipt_id FROM fulfillment_orders
                WHERE campaign_id=? ORDER BY id
                """,
                campaign);
    }

    private Map<String, String> oldScan(long campaign) {
        long run = scans.create(campaign);
        worker.process(scans.claim().orElseThrow());
        assertThat(scans.run(run).state()).isEqualTo("COMPLETED");
        var observed = new LinkedHashMap<String, String>();
        for (var diff : scans.diffs(run, 0, 100)) {
            String no = orders.find(Long.parseLong(diff.orderId())).requestNo();
            assertThat(observed.put(no, diff.diffType())).isNull();
        }
        return observed;
    }

    private SessionApi admin() throws Exception {
        return new SessionApi("http://127.0.0.1:" + port, "admin-demo", password);
    }

    private Map<String, String> statementScan(Map<String, Object> results) throws Exception {
        var admin = admin();
        String batch = uuid();
        long until = scans.now().minusSeconds(1).toEpochMilli();
        var create = Map.of("batchId", batch, "fromMs", until - 600_000, "untilMs", until);
        String advance = ROOT + "/" + batch + "/advance";
        var state = admin.call("POST", ROOT, create, 200);
        if (state.path("lastLine").asInt() == 0) state = admin.call("POST", advance, null, 200);
        assertThat(state.path("lastLine").asInt()).isEqualTo(3);
        admin.call("POST", advance, null, 503);
        assertThat(interruptSecondPage.get()).isFalse();
        // 切换会话，重交原批次。第二页失败不能让游标越过未提交的行。
        admin = admin();
        state = admin.call("POST", ROOT, create, 200);
        assertThat(state.path("lastLine").asInt()).isEqualTo(3);
        results.put("resumedAfterLine", state.path("lastLine").asInt());
        for (int n = 0; n < 100 && !"COMPLETED".equals(state.path("state").asString()); n++) {
            state = admin.call("POST", advance, null, 200);
        }
        assertThat(state.path("state").asString()).isEqualTo("COMPLETED");
        assertThat(state.path("lastLine").asInt()).isEqualTo(rows.size());
        String diffs = ROOT + "/" + batch + "/diffs?size=100";
        var initial = admin.call("GET", diffs, null, 200).path("items");
        assertThat(admin.call("POST", ROOT, create, 200).path("state").asString())
                .isEqualTo("COMPLETED");
        admin.call("POST", advance, null, 200);
        assertThat(admin.call("GET", diffs, null, 200).path("items")).isEqualTo(initial);
        assertThat(pages.get()).isEqualTo(6);
        results.put("importedPages", pages.get());
        results.put("changedFindingsAfterReplay", 0);
        var observed = new LinkedHashMap<String, String>();
        for (var item : initial) {
            var no = item.path("requestNo").asString();
            assertThat(observed.put(no, item.path("diffType").asString())).isNull();
        }
        return observed;
    }

    private void assess(Map<String, String> observed, Map<String, Object> report) {
        assertThat(labels.keySet()).containsAll(observed.keySet());
        int exact = 0;
        var counts = new LinkedHashMap<Label, Object>();
        for (var label : Label.values()) {
            var ids = labels.keySet().stream().filter(id -> labels.get(id) == label).toList();
            var raw = ids.stream().map(no -> observed.getOrDefault(no, "NONE")).toList();
            int hits = 0;
            for (var type : raw) {
                // 旧版已能发现远端成功、本地未决。按语义归一，凭证冲突的泛化告警另计。
                if (label.name().equals(type)
                        || (label == Label.LATE_SUCCESS
                                && "REMOTE_SUCCESS_LOCAL_OPEN".equals(type))) hits++;
            }
            exact += hits;
            counts.put(label, Map.of("samples", ids.size(), "observations", raw, "exact", hits));
            if (label == Label.NORMAL) assertThat(raw).containsOnly("NONE");
            else if (!BASELINE) assertThat(hits).as(label.name()).isEqualTo(ids.size());
        }
        report.put("byLabel", counts);
        report.put("anomalies", 12);
        report.put("anyAlerts", observed.size());
        report.put("exactLabels", exact);
        report.put("missedAlerts", 12 - observed.size());
        report.put("normalFalsePositives", 0);
    }

    private void wrongNumber(long campaign, Map<String, Object> report) {
        var absent =
                labels.keySet().stream().filter(id -> labels.get(id) == Label.LOCAL_ONLY).toList();
        var order = orders.byRequest(absent.getFirst());
        wrongAnswer = absent.getLast();
        jdbc.update(
                """
                UPDATE fulfillment_orders SET job_state='PAUSED' WHERE campaign_id=? AND status IN ('PENDING','UNKNOWN')
                """,
                campaign);
        jdbc.update(
                """
                UPDATE fulfillment_orders SET job_state='READY',next_action='QUERY',next_run_at=UTC_TIMESTAMP(3)
                WHERE id=?
                """,
                order.id());
        // 故意让供应商用 B 号回答 A 号；只跑一次查单，不执行下一次动作。
        properties.setWorkerEnabled(true);
        try {
            fulfillment.tick();
        } finally {
            properties.setWorkerEnabled(false);
        }
        await().atMost(Duration.ofSeconds(12))
                .until(
                        () ->
                                "READY".equals(orders.find(order.id()).jobState())
                                        && orders.find(order.id()).attemptCount() > 0);
        var updated = orders.find(order.id());
        String outcome =
                jdbc.queryForObject(
                        "SELECT outcome FROM fulfillment_attempts WHERE order_id=?",
                        String.class,
                        order.id());
        var recorded =
                jdbc.queryForObject(
                        "SELECT COUNT(*) FROM supplier_receipts WHERE order_id=?",
                        Integer.class,
                        order.id());
        assertThat(updated.status()).isEqualTo("UNKNOWN");
        assertThat(updated.nextAction()).isEqualTo(BASELINE ? "ISSUE" : "QUERY");
        assertThat(recorded).isEqualTo(BASELINE ? 1 : 0);
        assertThat(
                        jdbc.queryForObject(
                                "SELECT COUNT(*) FROM stock_ledger WHERE order_id=? AND entry_type='RELEASE'",
                                Integer.class,
                                order.id()))
                .isZero();
        report.put(
                "wrongNotFound",
                Map.of(
                        "outcome",
                        outcome,
                        "nextAction",
                        updated.nextAction(),
                        "recorded",
                        recorded,
                        "status",
                        updated.status(),
                        "released",
                        0));
    }

    private void respond(HttpExchange http) throws IOException {
        try (http) {
            if (!("Bearer " + properties.getApiToken())
                    .equals(http.getRequestHeaders().getFirst("Authorization"))) {
                http.sendResponseHeaders(401, -1);
                return;
            }
            if (!"GET".equals(http.getRequestMethod())) {
                issues.incrementAndGet();
                http.sendResponseHeaders(405, -1);
                return;
            }
            String path = http.getRequestURI().getPath();
            String key = path.substring(path.lastIndexOf('/') + 1);
            Object value;
            if (path.startsWith("/supplier/statements/")) {
                var params =
                        Arrays.stream(http.getRequestURI().getRawQuery().split("&"))
                                .map(v -> v.split("="))
                                .collect(
                                        Collectors.toMap(
                                                parts -> parts[0],
                                                parts -> Long.parseLong(parts[1])));
                int after = params.get("afterLine").intValue();
                if (after == 3 && interruptSecondPage.compareAndSet(true, false)) {
                    http.sendResponseHeaders(503, -1);
                    return;
                }
                value =
                        page(
                                key,
                                params.get("fromMs"),
                                params.get("untilMs"),
                                after,
                                params.get("limit").intValue());
                pages.incrementAndGet();
            } else {
                lookups.incrementAndGet();
                value =
                        live.getOrDefault(
                                key,
                                new Result(
                                        wrongAnswer == null ? key : wrongAnswer,
                                        null,
                                        null,
                                        "NOT_FOUND",
                                        null,
                                        null));
            }
            byte[] body = json.writeValueAsBytes(value);
            http.getResponseHeaders().set("Content-Type", "application/json");
            http.sendResponseHeaders(200, body.length);
            http.getResponseBody().write(body);
        }
    }

    private Object page(String batch, long from, long until, int after, int limit) {
        var page = new ArrayList<Map<String, Object>>();
        String checksum =
                SupplierProtocol.fingerprint(batch, Long.toString(from), Long.toString(until));
        int line = 0;
        for (var r : rows) {
            line++;
            checksum =
                    SupplierProtocol.fingerprint(
                            checksum,
                            Integer.toString(line),
                            r.requestNo(),
                            r.productCode(),
                            r.subjectRef(),
                            r.status(),
                            r.resultVersion().toString(),
                            r.voucherRef());
            if (line > after && line <= after + limit) {
                var row = new LinkedHashMap<String, Object>();
                row.put("lineNo", line);
                row.put("requestNo", r.requestNo());
                row.put("productCode", r.productCode());
                row.put("subjectRef", r.subjectRef());
                row.put("status", r.status());
                row.put("resultVersion", r.resultVersion());
                row.put("voucherRef", r.voucherRef());
                page.add(row);
            }
        }
        return Map.of(
                "batchId",
                batch,
                "fromMs",
                from,
                "untilMs",
                until,
                "totalRows",
                rows.size(),
                "checksum",
                checksum,
                "rows",
                page);
    }
}
