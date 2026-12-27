package com.example.voucherflow.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.campaign.CampaignDtos;
import com.example.voucherflow.campaign.model.ClaimMode;
import com.example.voucherflow.campaign.model.FulfillmentMode;
import com.example.voucherflow.fulfillment.FulfillmentFinalizer;
import com.example.voucherflow.fulfillment.FulfillmentProperties;
import com.example.voucherflow.fulfillment.SupplierCallbackService;
import com.example.voucherflow.fulfillment.SupplierStore;
import com.example.voucherflow.fulfillment.supplier.SupplierProtocol;
import com.example.voucherflow.fulfillment.supplier.SupplierStatementPage;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.example.voucherflow.support.SessionApi;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.test.context.TestPropertySource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** 受理单据与执行修复分开验证。通过供应商在应答查单前完成回调，复现跨 HTTP 状态变化。 */
@TestPropertySource(
        properties = {
            "voucherflow.fulfillment.enabled=true",
            "voucherflow.fulfillment.worker-enabled=false",
            "voucherflow.fulfillment.api-token=statement-test-only-api-token",
            "voucherflow.fulfillment.callback-secret=statement-test-only-callback-secret",
            "voucherflow.fulfillment.maintenance-ms=3600000",
            "voucherflow.reconciliation.interval-ms=3600000",
            "voucherflow.reconciliation.statement-grace-ms=60000"
        })
@Timeout(60)
class SupplierStatementSafetyIT extends MySqlIntegrationTest {
    private static final String ROOT = "/api/admin/reconciliation/statements";
    private static final AtomicInteger PERIOD = new AtomicInteger();
    private final String batch = UUID.randomUUID().toString();
    private final AtomicInteger lookups = new AtomicInteger();
    @Autowired FulfillmentProperties properties;
    @Autowired SupplierStore orders;
    @Autowired SupplierCallbackService callbacks;
    @Autowired FulfillmentFinalizer finalizer;
    @Autowired LocalReconciliationService local;
    @Autowired ObjectMapper json;

    @Value("${voucherflow.demo-users.admin-password}")
    String adminPassword;

    @Value("${voucherflow.demo-users.user-password}")
    String userPassword;

    private SessionApi admin;
    private SessionApi user;
    private String originalUrl;
    private HttpServer server;
    private SupplierStore.Order order;
    private SupplierStatementPage.Row row;
    private volatile SupplierProtocol.Result live;
    private long from;
    private long until;

    @BeforeEach
    void prepare() throws Exception {
        originalUrl = properties.getBaseUrl();
        var base = "http://127.0.0.1:" + port;
        admin = new SessionApi(base, "admin-demo", adminPassword);
        user = new SessionApi(base, "user-demo", userPassword);
        var now = Instant.now();
        var draft =
                new CampaignDtos.DraftRequest(
                        "核对回调",
                        "",
                        2,
                        now.minusSeconds(3600),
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
        String campaign =
                admin.call("POST", "/api/admin/campaigns", draft, 201).path("id").asString();
        admin.call("POST", "/api/admin/campaigns/" + campaign + "/publish", null, 200);
        order =
                orders.find(
                        user.call("POST", "/api/campaigns/" + campaign + "/claim", null, 202)
                                .path("orderId")
                                .asLong());
        // 不同测试的本地快照落在互斥账期，避免共享 MySQL 容器中其他活动的干扰。
        from = now.minusSeconds(300L * PERIOD.incrementAndGet()).toEpochMilli();
        until = from + 60_000;
        jdbc.update(
                "UPDATE fulfillment_orders SET created_at=? WHERE id=?",
                LocalDateTime.ofInstant(Instant.ofEpochMilli(from), ZoneOffset.UTC),
                order.id());
        row =
                new SupplierStatementPage.Row(
                        1,
                        order.requestNo(),
                        order.productCode(),
                        order.subjectRef(),
                        "SUCCEEDED",
                        2L,
                        UUID.randomUUID().toString());
        live = row.result();
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        properties.setBaseUrl("http://127.0.0.1:" + server.getAddress().getPort());
    }

    @AfterEach
    void stop() {
        properties.setBaseUrl(originalUrl);
        if (server != null) server.stop(0);
    }

    private void publish(boolean corrupt, boolean callback) {
        String checksum = row.extend(SupplierStatementPage.seed(batch, from, until));
        var statement =
                new SupplierStatementPage(
                        batch, from, until, 1L, corrupt ? "0".repeat(64) : checksum, List.of(row));
        server.createContext(
                "/supplier/",
                http -> {
                    try (http) {
                        String path = http.getRequestURI().getPath();
                        Object body;
                        if (path.equals("/supplier/statements/" + batch)) {
                            body = statement;
                        } else if (path.equals("/supplier/fulfillments/" + order.requestNo())
                                && "GET".equals(http.getRequestMethod())) {
                            if (lookups.incrementAndGet() == 1 && callback) applyCallback();
                            body = live;
                        } else {
                            http.sendResponseHeaders(404, -1);
                            return;
                        }
                        byte[] bytes = json.writeValueAsBytes(body);
                        http.getResponseHeaders().set("Content-Type", "application/json");
                        http.sendResponseHeaders(200, bytes.length);
                        http.getResponseBody().write(bytes);
                    }
                });
        server.start();
    }

    private void applyCallback() {
        receiveSuccess();
        long receipt =
                jdbc.queryForObject(
                        "SELECT id FROM supplier_receipts WHERE order_id=? AND source='CALLBACK'",
                        Long.class,
                        order.id());
        finalizer.applyReceipt(receipt);
    }

    private void receiveSuccess() {
        var payload =
                new SupplierProtocol.Callback(
                        UUID.randomUUID().toString(),
                        row.requestNo(),
                        row.productCode(),
                        row.subjectRef(),
                        "SUCCEEDED",
                        row.resultVersion(),
                        row.voucherRef() == null ? UUID.randomUUID().toString() : row.voucherRef());
        byte[] bytes = json.writeValueAsBytes(payload);
        String now = Long.toString(Instant.now().getEpochSecond());
        callbacks.accept(
                now, SupplierProtocol.sign(properties.getCallbackSecret(), now, bytes), bytes);
    }

    private void create() throws Exception {
        var response =
                admin.call(
                        "POST",
                        ROOT,
                        Map.of("batchId", batch, "fromMs", from, "untilMs", until),
                        200);
        assertThat(response.path("localCount").asLong()).isOne();
    }

    private JsonNode advance() throws Exception {
        return admin.call("POST", ROOT + "/" + batch + "/advance", null, 200);
    }

    private JsonNode diffs() throws Exception {
        return admin.call("GET", ROOT + "/" + batch + "/diffs", null, 200).path("items");
    }

    private void importAndCheck() throws Exception {
        create();
        assertThat(advance().path("state").asString()).isEqualTo("WAITING");
        assertThat(advance().path("state").asString()).isEqualTo("WAITING");
        assertThat(lookups.get()).isZero();
        assertThat(diffs().size()).isZero();
        // 只推进此批宽限期，避免等待墙钟或影响其他任务。
        assertThat(
                        jdbc.update(
                                "UPDATE supplier_statements SET check_after=UTC_TIMESTAMP(3)-INTERVAL 1 SECOND WHERE batch_id=?",
                                batch))
                .isOne();
        var step = advance();
        for (int n = 0; n < 3 && !"COMPLETED".equals(step.path("state").asString()); n++)
            step = advance();
        assertThat(step.path("state").asString()).isEqualTo("COMPLETED");
        assertThat(lookups.get()).isOne();
    }

    private void assertSingleVoucher(int repairs) {
        var stats = local.inspect(order.campaignId());
        assertThat(stats.consistent()).isTrue();
        assertThat(stats.voucherCount()).isOne();
        assertThat(stats.confirmCount()).isOne();
        assertThat(stats.releaseCount()).isZero();
        assertThat(
                        jdbc.queryForObject(
                                "SELECT COUNT(*) FROM repair_commands WHERE order_id=?",
                                Integer.class,
                                order.id()))
                .isEqualTo(repairs);
    }

    @Test
    void corruptHashCannotDispatchEvenOnReplay() throws Exception {
        publish(true, false);
        create();
        assertThat(advance().path("state").asString()).isEqualTo("INVALID");
        assertThat(advance().path("state").asString()).isEqualTo("INVALID");
        assertThat(lookups.get()).isZero();
        assertThat(diffs().size()).isZero();
        assertThat(orders.find(order.id()).revision()).isEqualTo(order.revision());
        assertThat(local.inspect(order.campaignId()).reservedStock()).isOne();
        user.call("GET", ROOT + "/" + batch + "/diffs", null, 403);
        user.call("POST", ROOT + "/" + batch + "/advance", null, 403);
    }

    @Test
    void callbackCommitsDuringLookupAndClearsTheApparentMismatch() throws Exception {
        publish(false, true);
        importAndCheck();
        assertThat(diffs().size()).isZero();
        assertThat(orders.find(order.id()).status()).isEqualTo("FULFILLED");
        assertSingleVoucher(0);
    }

    @Test
    void storedSuccessBlocksReleaseBeforeTheCallbackIsApplied() throws Exception {
        row =
                new SupplierStatementPage.Row(
                        1,
                        order.requestNo(),
                        order.productCode(),
                        order.subjectRef(),
                        "REJECTED",
                        2L,
                        null);
        live = row.result();
        publish(false, false);
        importAndCheck();
        var id = diffs().get(0).path("repairDiffId").asString();
        var path = "/api/admin/reconciliation/diffs/" + id;
        assertThat(
                        admin.call("GET", path + "/repair-preview", null, 200)
                                .path("allowedOperations")
                                .get(0)
                                .asString())
                .isEqualTo("RELEASE");
        receiveSuccess();
        assertThat(
                        admin.call("GET", path + "/repair-preview", null, 200)
                                .path("allowedOperations")
                                .size())
                .isZero();
        var request =
                new ReconciliationDtos.RepairRequest(
                        UUID.randomUUID(), order.revision(), RepairOperation.RELEASE, "核对拒绝");
        admin.call("POST", path + "/repair", request, 409);
        assertThat(local.inspect(order.campaignId()).releaseCount()).isZero();
        assertThat(local.inspect(order.campaignId()).reservedStock()).isOne();
    }

    @Test
    void wrongLiveRequestCannotBlockCompletionOrAuthorizeRepair() throws Exception {
        live =
                new SupplierProtocol.Result(
                        UUID.randomUUID().toString(), null, null, "NOT_FOUND", null, null);
        publish(false, false);
        importAndCheck();
        var finding = diffs().get(0);
        assertThat(finding.path("diffType").asString()).isEqualTo("UNVERIFIED");
        assertThat(finding.path("state").asString()).isEqualTo("REVIEW_ONLY");
        assertThat(local.inspect(order.campaignId()).reservedStock()).isOne();
    }

    @Test
    void acceptedCanSucceedDuringTheGracePeriodWithoutAuthorizingRepair() throws Exception {
        row =
                new SupplierStatementPage.Row(
                        1,
                        order.requestNo(),
                        order.productCode(),
                        order.subjectRef(),
                        "ACCEPTED",
                        1L,
                        null);
        publish(false, false);
        importAndCheck();
        var finding = diffs().get(0);
        assertThat(finding.path("diffType").asString()).isEqualTo("LATE_SUCCESS");
        assertThat(finding.path("state").asString()).isEqualTo("REVIEW_ONLY");
    }

    @Test
    void lateSuccessNeedsExplicitRepairAndReplaysOneReceipt() throws Exception {
        publish(false, false);
        importAndCheck();
        String path = latePreview();
        var request = command();
        var receipt = admin.call("POST", path, request, 200);
        assertThat(receipt.path("diffState").asString()).isEqualTo("RESOLVED");
        assertThat(admin.call("POST", path, request, 200)).isEqualTo(receipt);
        assertThat(diffs().get(0).path("state").asString()).isEqualTo("RESOLVED");
        assertSingleVoucher(1);
    }

    @Test
    void differentVoucherAfterPreviewCannotSettleTheOrder() throws Exception {
        publish(false, false);
        importAndCheck();
        String path = latePreview();
        live =
                new SupplierProtocol.Result(
                        row.requestNo(),
                        row.productCode(),
                        row.subjectRef(),
                        "SUCCEEDED",
                        row.resultVersion(),
                        UUID.randomUUID().toString());
        admin.call("POST", path, command(), 409);
        var stats = local.inspect(order.campaignId());
        assertThat(stats.consistent()).isTrue();
        assertThat(stats.reservedStock()).isOne();
        assertThat(stats.voucherCount()).isZero();
        assertThat(stats.releaseCount()).isZero();
        assertThat(
                        jdbc.queryForObject(
                                "SELECT COUNT(*) FROM repair_commands WHERE order_id=?",
                                Integer.class,
                                order.id()))
                .isZero();
    }

    private String latePreview() throws Exception {
        var findings = diffs();
        assertThat(findings.size()).isOne();
        assertThat(findings.get(0).path("diffType").asString()).isEqualTo("LATE_SUCCESS");
        String path =
                "/api/admin/reconciliation/diffs/"
                        + findings.get(0).path("repairDiffId").asString();
        var preview = admin.call("GET", path + "/repair-preview", null, 200);
        assertThat(preview.path("allowedOperations").get(0).asString()).isEqualTo("CONFIRM");
        assertThat(preview.path("currentRevision").asLong()).isEqualTo(order.revision());
        assertThat(orders.find(order.id()).status()).isEqualTo("PENDING");
        assertThat(local.inspect(order.campaignId()).reservedStock()).isOne();
        return path + "/repair";
    }

    private ReconciliationDtos.RepairRequest command() {
        return new ReconciliationDtos.RepairRequest(
                UUID.randomUUID(), order.revision(), RepairOperation.CONFIRM, "复核供应商晚到成功");
    }
}
