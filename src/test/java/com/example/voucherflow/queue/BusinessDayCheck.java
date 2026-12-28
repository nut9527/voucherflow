package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.voucherflow.fulfillment.FulfillmentFinalizer;
import com.example.voucherflow.fulfillment.FulfillmentProperties;
import com.example.voucherflow.fulfillment.SupplierReceiptStore;
import com.example.voucherflow.fulfillment.SupplierStore;
import com.example.voucherflow.fulfillment.supplier.SupplierProtocol;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.example.voucherflow.support.SessionApi;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.containers.GenericContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** 用真实会话演示营业日。仅测试夹具创建第二个顾客、推进截止时间和控制后台消费时点。 */
@TestPropertySource(
        properties = {
            "voucherflow.session-store=redis",
            "voucherflow.inventory.unit-pool-publication-enabled=true",
            "VF_CLAIM_SQL_DEFAULT=true",
            "voucherflow.messaging.inbox-producer-enabled=true",
            "voucherflow.messaging.inbox-route-enabled=true",
            "voucherflow.messaging.inbox-capacity-per-campaign=8",
            "voucherflow.messaging.ticket-secret=isolated-business-day-claim-ticket-validation",
            "voucherflow.fulfillment.enabled=true",
            "voucherflow.fulfillment.worker-enabled=false",
            "voucherflow.fulfillment.api-token=business-day-test-only-local",
            "voucherflow.fulfillment.callback-secret=business-day-local-callback-verification-only"
        })
class BusinessDayCheck extends MySqlIntegrationTest {
    @TestConfiguration(proxyBeanMethods = false)
    static class Peers {
        @Bean
        @ServiceConnection(name = "redis")
        GenericContainer<?> redis() {
            return new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);
        }
    }

    @Autowired ClaimInboxProcessor worker;
    @Autowired SupplierStore suppliers;
    @Autowired SupplierReceiptStore receipts;
    @Autowired FulfillmentProperties fulfillment;
    @Autowired FulfillmentFinalizer finalizer;
    @Autowired ObjectMapper json;

    @Value("${voucherflow.demo-users.user-password}")
    String password;

    @Value("${voucherflow.demo-users.admin-password}")
    String adminPassword;

    private SessionApi admin, buyer;
    private String base;
    private static final String STORES = "/api/admin/stores";
    private static final String CAMPAIGNS = "/api/admin/campaigns";
    private static final String CLAIMS = "/api/admin/claims/";
    private static final String WALLET = "/api/me/vouchers";
    private static final String SCAN = "/api/clerk/redemptions";

    @BeforeEach
    void login() throws Exception {
        base = "http://127.0.0.1:" + port;
        admin = new SessionApi(base, "admin-demo", adminPassword);
        buyer = new SessionApi(base, "user-demo", password);
    }

    // 对外报告和断言错误都不回显会话、票据、响应体或券码。
    private JsonNode request(
            SessionApi client,
            String method,
            String path,
            Object body,
            int status,
            Map<String, String> headers)
            throws Exception {
        var response = client.exchange(method, path, body, headers, BodyHandlers.ofString());
        var result = json.readTree(response.body());
        assertThat(response.statusCode())
                .as("%s %s %s", method, path, result.path("code").asString(""))
                .isEqualTo(status);
        return status >= 400 ? result : result.path("data");
    }

    private JsonNode get(SessionApi client, String path) throws Exception {
        return request(client, "GET", path, null, 200, Map.of());
    }

    private JsonNode post(SessionApi client, String path, Object body, int status)
            throws Exception {
        return request(client, "POST", path, body, status, Map.of());
    }

    private String store(String name) throws Exception {
        return post(admin, STORES, Map.of("name", name), 201).path("id").asString();
    }

    private String clerk(String store, String username) throws Exception {
        return post(
                        admin,
                        STORES + "/" + store + "/clerks",
                        Map.of("username", username, "password", password),
                        201)
                .path("id")
                .asString();
    }

    private String publish(String store, String mode, boolean remote) throws Exception {
        var now = Instant.now();
        var draft =
                json.createObjectNode()
                        .put("storeId", store)
                        .put("name", "营业日-" + mode)
                        .put("description", "门店营业日")
                        .put("redeemableItem", "咖啡")
                        .put("usageRules", "限本店一杯")
                        .put("claimMode", mode)
                        .put("fulfillmentMode", remote ? "SUPPLIER" : "LOCAL")
                        .put("totalStock", 5)
                        .put("startAt", now.minusSeconds(120).toString())
                        .put("endAt", now.plusSeconds(3600).toString())
                        .put("redeemEndAt", now.plusSeconds(7200).toString());
        if (remote)
            draft.put("supplierId", "simulator")
                    .put("productCode", "coffee")
                    .put("contractVersion", "v1");
        var id = post(admin, CAMPAIGNS, draft, 201).path("id").asString();
        post(admin, CAMPAIGNS + "/" + id + "/publish", null, 200);
        return id;
    }

    private String claim(String campaign) {
        return "/api/campaigns/" + campaign + "/claim";
    }

    private JsonNode wallet(String id) throws Exception {
        return get(buyer, WALLET + "/" + id);
    }

    private JsonNode settlement(String store) throws Exception {
        return get(admin, STORES + "/" + store + "/settlement");
    }

    @Test
    void openSellRecoverRedeemAndCloseBothStores() throws Exception {
        var from = Instant.now().minusSeconds(15);
        String a = store("甲店"), b = store("乙店");
        String lead = clerk(a, "day-lead"), backup = clerk(a, "day-backup");
        clerk(b, "day-east");
        var first = new SessionApi(base, "day-lead", password);
        var second = new SessionApi(base, "day-backup", password);
        var east = new SessionApi(base, "day-east", password);
        jdbc.update(
                """
                INSERT INTO users(username,password_hash,role)
                SELECT 'day-guest',password_hash,'USER' FROM users WHERE username='user-demo'
                """);
        var guest = new SessionApi(base, "day-guest", password);
        String direct = publish(a, "DIRECT", false), queued = publish(a, "QUEUED", false);
        String partner = publish(a, "DIRECT", true), eastCampaign = publish(b, "DIRECT", false);
        var local = wallet(post(buyer, claim(direct), null, 201).path("voucherId").asString());
        assertThat(local.path("status").asString()).isEqualTo("UNUSED");
        assertThat(local.path("storeId").asString()).isEqualTo(a);
        assertThat(local.path("redeemableItem").asString()).isEqualTo("咖啡");
        assertThat(local.path("usageRules").asString()).isEqualTo("限本店一杯");
        assertThat(local.path("expiresAt").asString()).isNotBlank();
        var eastVoucher =
                wallet(post(buyer, claim(eastCampaign), null, 201).path("voucherId").asString());
        var eastCode = Map.of("code", eastVoucher.path("redemptionCode").asString());
        post(first, SCAN, eastCode, 403);
        post(east, SCAN, eastCode, 200);

        var accepted =
                buyer.exchange("POST", claim(queued), null, Map.of(), BodyHandlers.ofString());
        assertThat(accepted.statusCode()).isEqualTo(202);
        var receipt = json.readTree(accepted.body()).path("data");
        String number = receipt.path("claimId").asString();
        assertThat(get(admin, CLAIMS + number).path("status").asString()).isEqualTo("QUEUED");
        var ticket = Map.of("X-Claim-Ticket", receipt.path("ticket").asString());
        String query = "/api/me/claims/" + number + "?includeVoucher=true";
        post(buyer, "/api/auth/logout", null, 200);
        assertThat(worker.process(Long.parseLong(queued), 5)).isOne();
        buyer = new SessionApi(base, "user-demo", password);
        TimeUnit.SECONDS.sleep(
                Integer.parseInt(accepted.headers().firstValue("Retry-After").orElseThrow()));
        request(guest, "GET", query, null, 404, ticket);
        var found = get(buyer, "/api/me/claims/by-campaign/" + queued + "?includeVoucher=true");
        assertThat(found.path("claimId").asString()).isEqualTo(number);
        var replay = request(buyer, "GET", query, null, 200, ticket);
        assertThat(replay.path("voucherId").asString())
                .isEqualTo(found.path("voucherId").asString());
        var code = Map.of("code", found.path("voucher").path("redemptionCode").asString());
        post(east, SCAN, code, 403);
        var before = settlement(a);
        assertThat(before.path("available").asInt()).isEqualTo(2);
        JsonNode winning;
        try (var scans = Executors.newVirtualThreadPerTaskExecutor()) {
            var start = new CountDownLatch(1);
            var jobs =
                    List.of(first, second).stream()
                            .map(
                                    c ->
                                            scans.submit(
                                                    () -> {
                                                        start.await();
                                                        return post(c, SCAN, code, 200);
                                                    }))
                            .toList();
            start.countDown();
            var x = jobs.get(0).get(12, TimeUnit.SECONDS);
            var y = jobs.get(1).get(12, TimeUnit.SECONDS);
            assertThat(x.path("replayed").asBoolean()).isNotEqualTo(y.path("replayed").asBoolean());
            winning = x.path("replayed").asBoolean() ? y : x;
            // 丢弃第一次扫码的响应，店员仅凭原码再次确认。
            var again = post(second, SCAN, code, 200);
            for (String field : List.of("id", "createdAt", "operatorId", "storeId", "voucherId")) {
                assertThat(x.path(field)).isEqualTo(y.path(field)).isEqualTo(again.path(field));
            }
            assertThat(again.path("replayed").asBoolean()).isTrue();
        }
        assertThat(wallet(found.path("voucherId").asString()).path("status").asString())
                .isEqualTo("USED");
        var trace = get(admin, CLAIMS + number);
        assertThat(trace.path("redemption").path("id")).isEqualTo(winning.path("id"));
        String timeline =
                "/api/admin/fulfillments/" + trace.path("orderId").asString() + "/timeline";
        assertThat(get(admin, timeline).path("entries").toString()).contains("REDEEMED");
        var previous =
                get(admin, STORES + "/" + a + "/settlement?asOf=" + before.path("asOf").asString());
        assertThat(previous.path("used").asInt()).isZero();

        // 直领供应商券返回的是订单。丢响应后只查询原订单，不重放领取请求。
        assertThat(
                        buyer.exchange(
                                        "POST",
                                        claim(partner),
                                        null,
                                        Map.of(),
                                        BodyHandlers.discarding())
                                .statusCode())
                .isEqualTo(202);
        String byCampaign = "/api/me/fulfillments/by-campaign/" + partner;
        String order = get(buyer, byCampaign).path("orderId").asString();
        assertThat(settlement(a).path("pending").asInt()).isOne();
        String progress = "/api/admin/fulfillments/" + order + "/timeline";
        var pending = get(admin, progress).path("order");
        assertThat(pending.path("missingEvidence").asString()).isEqualTo("SUPPLIER_TERMINAL");
        assertThat(pending.path("lastConfirmedAt").asString()).isNotBlank();
        assertThat(pending.path("nextCheckAt").asString()).isNotBlank();
        jdbc.update(
                "UPDATE fulfillment_orders SET expires_at=TIMESTAMPADD(SECOND,-1,UTC_TIMESTAMP(3)) WHERE id=?",
                order);
        callback(Long.parseLong(order));
        var late = wallet(get(buyer, byCampaign).path("voucherId").asString());
        assertThat(late.path("status").asString()).isEqualTo("EXPIRED");
        assertThat(late.path("reviewHint").asString()).contains("复核");
        assertThat(get(buyer, "/api/me/notifications").path("items").toString()).contains("联系门店复核");
        var failure =
                post(first, SCAN, Map.of("code", late.path("redemptionCode").asString()), 409);
        assertThat(failure.path("code").asString()).isEqualTo("VOUCHER_EXPIRED");
        assertThat(get(admin, progress).path("order").path("nextAction").asString())
                .isEqualTo("REVIEW_MANUALLY");
        for (var item : get(buyer, WALLET).path("items")) {
            assertThat(
                            item.path("redemptionCode").isNull()
                                    || item.path("redemptionCode").isMissingNode())
                    .isTrue();
        }

        String range = "from=" + from + "&until=" + Instant.now().plusSeconds(1);
        String shift = SCAN + "?storeId=" + a + "&" + range;
        assertThat(get(first, shift).path("total").asLong()).isOne();
        request(east, "GET", shift, null, 403, Map.of());
        String access = STORES + "/" + a + "/clerks/";
        post(
                admin,
                access + lead + "/transfer",
                Map.of("targetStoreId", b, "reason", "交接到乙店"),
                200);
        post(admin, access + backup + "/disable", Map.of("reason", "结束代班"), 200);
        for (var old : List.of(first, second)) {
            request(old, "GET", shift, null, 403, Map.of());
            post(old, SCAN, Map.of("code", local.path("redemptionCode").asString()), 403);
        }
        var closing = get(admin, STORES + "/" + a + "/redemptions?" + range);
        assertThat(closing.path("total").asLong()).isOne();
        assertThat(closing.path("items").get(0).path("id")).isEqualTo(winning.path("id"));
        var totals = settlement(a);
        assertThat(totals.path("issued").asLong()).isEqualTo(3);
        for (String field : List.of("available", "used", "expiredUnused", "receipts")) {
            assertThat(totals.path(field).asLong()).as(field).isOne();
        }
        assertThat(totals.path("pending").asLong()).isZero();
        assertThat(totals.path("consistent").asBoolean()).isTrue();
        var cutoff = totals.path("asOf").asString();
        var eastTotals = get(admin, STORES + "/" + b + "/settlement?asOf=" + cutoff);
        assertThat(eastTotals.path("issued").asLong()).isOne();
        assertThat(eastTotals.path("used").asLong()).isOne();
        request(east, "GET", STORES + "/" + b + "/settlement", null, 403, Map.of());
        request(
                admin,
                "GET",
                STORES + "/" + b + "/settlement?campaignId=" + direct,
                null,
                404,
                Map.of());
        for (String id : List.of(direct, queued, partner, eastCampaign)) {
            var report = get(admin, CAMPAIGNS + "/" + id + "/stats/diagnostics");
            assertThat(report.path("consistent").asBoolean()).as("campaign %s", id).isTrue();
            var shop = id.equals(eastCampaign) ? b : a;
            var one =
                    get(
                            admin,
                            STORES
                                    + "/"
                                    + shop
                                    + "/settlement?campaignId="
                                    + id
                                    + "&asOf="
                                    + cutoff);
            assertThat(one.path("issued").asLong()).isOne();
            assertThat(one.path("consistent").asBoolean()).isTrue();
        }
        var output = Path.of("target/business-day/result.json");
        Files.createDirectories(output.getParent());
        json.writeValue(
                output.toFile(),
                Map.of(
                        "stores",
                        List.of(totals, eastTotals),
                        "campaigns",
                        List.of(direct, queued, partner, eastCampaign),
                        "claimId",
                        number,
                        "receiptId",
                        winning.path("id").asString(),
                        "reviewOrderId",
                        order,
                        "shiftTotal",
                        1));
    }

    private void callback(long id) throws Exception {
        var order = suppliers.find(id);
        var callback =
                new SupplierProtocol.Callback(
                        UUID.randomUUID().toString(),
                        order.requestNo(),
                        order.productCode(),
                        order.subjectRef(),
                        "SUCCEEDED",
                        1L,
                        "local-" + id);
        String time = Long.toString(Instant.now().getEpochSecond());
        var signature =
                SupplierProtocol.sign(
                        fulfillment.getCallbackSecret(), time, json.writeValueAsBytes(callback));
        request(
                buyer,
                "POST",
                "/api/supplier/callbacks",
                callback,
                200,
                Map.of("X-Supplier-Timestamp", time, "X-Supplier-Signature", signature));
        var pending = receipts.pending(32);
        assertThat(pending).hasSize(1);
        assertThat(finalizer.applyReceipt(pending.getFirst()).disposition()).isEqualTo("APPLIED");
    }

    @Test
    void aCompletedOrderWithoutItsVoucherAtCutoffDoesNotBalance() throws Exception {
        String shop = store("跨日结算");
        String id = publish(shop, "DIRECT", false);
        var voucher = post(buyer, claim(id), null, 201).path("voucherId").asString();
        var before = settlement(shop);
        assertThat(before.path("consistent").asBoolean()).isTrue();
        // 只移动隔离库中券的业务时间，模拟截止点已有成功订单但对应券尚未出现。
        jdbc.update(
                "UPDATE user_vouchers SET issued_at=TIMESTAMPADD(MINUTE,1,issued_at) WHERE id=?",
                voucher);
        var report =
                get(
                        admin,
                        STORES + "/" + shop + "/settlement?asOf=" + before.path("asOf").asString());
        assertThat(report.path("issued").asLong()).isOne();
        assertThat(report.path("available").asLong()).isZero();
        assertThat(report.path("consistent").asBoolean()).isFalse();
    }

    @Test
    void admissionDoesNotPromiseIssuanceAndUnknownIsNotRejection() throws Exception {
        var a = store("截止时间演练");
        var unknown = CLAIMS + UUID.randomUUID();
        request(admin, "GET", unknown, null, 404, Map.of());
        assertThat(get(admin, unknown + "?includeUnconfirmed=true").path("status").asString())
                .isEqualTo("UNCONFIRMED");
        for (String outcome : List.of("CAMPAIGN_DISABLED", "CAMPAIGN_ENDED")) {
            String id = publish(a, "QUEUED", false);
            assertThat(
                            buyer.exchange(
                                            "POST",
                                            claim(id),
                                            null,
                                            Map.of(),
                                            BodyHandlers.discarding())
                                    .statusCode())
                    .isEqualTo(202);
            if (outcome.equals("CAMPAIGN_DISABLED")) {
                post(admin, CAMPAIGNS + "/" + id + "/disable", null, 200);
            } else {
                jdbc.update(
                        "UPDATE campaigns SET end_at=TIMESTAMPADD(SECOND,-1,UTC_TIMESTAMP(3)) WHERE id=?",
                        id);
            }
            assertThat(worker.process(Long.parseLong(id), 1)).isOne();
            var recovered = get(buyer, "/api/me/claims/by-campaign/" + id);
            var trace = get(admin, CLAIMS + recovered.path("claimId").asString());
            assertThat(trace.path("status").asString()).isEqualTo("REJECTED");
            assertThat(trace.path("reason").asString()).isEqualTo(outcome);
            assertThat(trace.path("orderId").isNull()).isTrue();
        }
        assertThat(settlement(a).path("issued").asInt()).isZero();
    }
}
