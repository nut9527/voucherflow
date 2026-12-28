package com.example.voucherflow.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;

import com.example.voucherflow.support.MySqlIntegrationTest;
import com.example.voucherflow.support.SessionApi;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.containers.GenericContainer;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/** 真实 HTTP、Redis 会话、SQL 受理与后台 Worker。仅在第二次发券成功后丢弃缓存更新与唤醒。 */
@TestPropertySource(
        properties = {
            "voucherflow.session-store=redis",
            "voucherflow.inventory.local-buckets=1",
            "voucherflow.inventory.unit-pool-publication-enabled=true",
            "VF_CLAIM_SQL_DEFAULT=true",
            "voucherflow.messaging.integrated-claim-flow=true",
            "voucherflow.messaging.inbox-producer-enabled=true",
            "voucherflow.messaging.inbox-admission-batch-size=32",
            "voucherflow.messaging.inbox-batch-lookup=true",
            "voucherflow.messaging.inbox-worker-enabled=true",
            "voucherflow.messaging.inbox-worker-batch-size=32",
            "voucherflow.messaging.inbox-capacity-per-campaign=4",
            "voucherflow.messaging.ticket-secret=integrated-wait-test-only-at-least-32-bytes",
            "voucherflow.messaging.status-cache-enabled=true",
            "voucherflow.messaging.result-wait-enabled=true",
            "voucherflow.messaging.result-voucher-batch-size=32"
        })
class ClaimIntegratedWaitIT extends MySqlIntegrationTest {
    @TestConfiguration(proxyBeanMethods = false)
    static class Peers {
        @Bean
        @ServiceConnection(name = "redis")
        GenericContainer<?> redis() {
            return new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);
        }
    }

    @MockitoSpyBean ClaimDecisions decisions;
    @Autowired MeterRegistry metrics;
    @Autowired ObjectMapper json;

    @Value("${voucherflow.messaging.result-ready-inline:false}")
    boolean inlineReady;

    @Value("${voucherflow.demo-users.user-password}")
    String userPassword;

    @Value("${voucherflow.demo-users.admin-password}")
    String adminPassword;

    @Test
    void waitReturnsOnlyTheOwnersVoucherEvenIfPublicationIsLostAfterCommit() throws Exception {
        String base = "http://127.0.0.1:" + port;
        var admin = new SessionApi(base, "admin-demo", adminPassword);
        var owner = new SessionApi(base, "user-demo", userPassword);
        long user =
                jdbc.queryForObject("SELECT id FROM users WHERE username='user-demo'", Long.class);
        jdbc.update(
                "INSERT INTO users(username,password_hash,role) SELECT ?,password_hash,role FROM users WHERE id=?",
                "other-integrated-wait",
                user);
        var other = new SessionApi(base, "other-integrated-wait", userPassword);
        long campaign = publish(admin);
        verifyClaim(campaign, user, owner, other, false);
        var found =
                owner.call(
                        "GET",
                        "/api/me/claims/by-campaign/" + campaign + "?includeVoucher=true",
                        null,
                        200);
        assertThat(found.path("claimId").asString())
                .isEqualTo(ClaimCommand.idFor(campaign, user).toString());
        admin.call(
                "POST",
                "/api/admin/stores/" + testStoreId() + "/clerks",
                Map.of("username", "sql-wait-clerk", "password", userPassword),
                201);
        var clerk = new SessionApi(base, "sql-wait-clerk", userPassword);
        var redeemed =
                clerk.call(
                        "POST",
                        "/api/clerk/redemptions",
                        Map.of("code", found.path("voucher").path("redemptionCode").asString()),
                        200);
        assertThat(redeemed.path("voucherId").asString())
                .isEqualTo(found.path("voucherId").asString());
        await().atMost(Duration.ofSeconds(3))
                .until(() -> metrics.get("vf.claim.inbox.publish.time").timer().count() == 1);

        doThrow(new IllegalStateException("simulated post-commit publication loss"))
                .when(decisions)
                .publishResults(anyList());
        verifyClaim(publish(admin), user, owner, other, true);
        assertThat(metrics.get("vf.claim.inbox.publish.time").timer().count()).isOne();
        assertThat(metrics.get("vf.claim.result.wait.active").gauge().value()).isZero();
        long callbacks = metrics.get("vf.claim.result.wait.callback.delay").timer().count();
        double inline = metrics.get("vf.claim.result.wait.inline").counter().count();
        if (inlineReady) assertThat(inline).isPositive();
        else assertThat(inline).isZero();
        assertThat(callbacks).isPositive();
        assertThat(callbacks + inline).isEqualTo(4);
    }

    private void verifyClaim(
            long campaign, long user, SessionApi owner, SessionApi other, boolean lost)
            throws Exception {
        var receipt = owner.call("POST", "/api/campaigns/" + campaign + "/claim", null, 202);
        var id = ClaimCommand.idFor(campaign, user);
        String url = receipt.path("resultWaitUrl").asString();
        assertThat(receipt.path("claimId").asString()).isEqualTo(id.toString());
        assertThat(url).isEqualTo("/api/me/claims/" + id + "/wait");
        String query = url + "?includeVoucher=true";
        var ticket = Map.of("X-Claim-Ticket", receipt.path("ticket").asString());
        if (lost) {
            await().atMost(Duration.ofSeconds(3))
                    .until(
                            () ->
                                    metrics.get("vf.claim.inbox.publish.errors").counter().count()
                                            == 1);
        }
        var response = owner.exchange("GET", query, null, ticket, BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Cache-Control")).contains("no-store, private");
        var data = json.readTree(response.body()).path("data");
        assertThat(data.path("status").asString()).isEqualTo("FULFILLED");
        assertThat(data.path("claimId").asString()).isEqualTo(id.toString());
        if (lost) verify(decisions).find(id, user);
        var voucher = data.path("voucher");
        assertThat(voucher.path("status").asString()).isEqualTo("UNUSED");
        assertThat(voucher.path("id").asString()).isEqualTo(data.path("voucherId").asString());
        assertThat(voucher.path("orderId").asString()).isEqualTo(data.path("orderId").asString());
        assertThat(owner.call("GET", query, null, 200, ticket).path("voucher").equals(voucher))
                .isTrue();
        other.call("GET", query, null, 404, ticket);
        owner.call("GET", query, null, 404);
        assertThat(
                        jdbc.queryForObject(
                                """
                SELECT COUNT(*) FROM user_vouchers v
                JOIN fulfillment_orders o ON o.id=v.order_id AND o.user_id=v.user_id AND o.campaign_id=v.campaign_id
                JOIN claim_inbox i ON i.campaign_id=v.campaign_id AND i.user_id=v.user_id
                WHERE i.status='DONE' AND i.claim_id=? AND v.campaign_id=? AND v.user_id=? AND v.store_id=?
                  AND v.id=? AND o.id=? AND v.redemption_code=? AND v.status='UNUSED' AND o.status='FULFILLED'
                """,
                                Long.class,
                                id.toString(),
                                campaign,
                                user,
                                testStoreId(),
                                voucher.path("id").asString(),
                                voucher.path("orderId").asString(),
                                voucher.path("redemptionCode").asString()))
                .isOne();
        assertThat(
                        jdbc.queryForObject(
                                "SELECT COUNT(*) FROM user_vouchers WHERE campaign_id=?",
                                Long.class,
                                campaign))
                .isOne();
        assertThat(
                        jdbc.queryForObject(
                                "SELECT COUNT(*) FROM claim_inbox_slots WHERE campaign_id=? AND occupied=TRUE",
                                Long.class,
                                campaign))
                .isZero();
    }

    @Test
    void unavailableUnitBrokerStaysDraftUntilReroutedToSql() throws Exception {
        var admin = new SessionApi("http://127.0.0.1:" + port, "admin-demo", adminPassword);
        var request = draft().put("claimEngineVersion", 2);
        String path = "/api/admin/campaigns";
        String id = admin.call("POST", path, request, 201).path("id").asString();
        String campaign = path + "/" + id;
        var response =
                admin.exchange(
                        "POST", campaign + "/publish", null, Map.of(), BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(409);
        var error = json.readTree(response.body());
        assertThat(error.path("code").asString()).isEqualTo("INVALID_CAMPAIGN_STATE");
        var blocked = admin.call("GET", campaign, null, 200);
        assertThat(blocked.path("status").asString()).isEqualTo("DRAFT");
        assertThat(blocked.path("claimDispatch").asString()).isEqualTo("BROKER");
        assertThat(blocked.path("claimRouteIssue").asString())
                .isNotBlank()
                .isEqualTo(error.path("message").asString());
        assertThat(
                        jdbc.queryForObject(
                                "SELECT COUNT(*) FROM campaign_stock_buckets WHERE campaign_id=?",
                                Long.class,
                                id))
                .isZero();
        var fixed = admin.call("PUT", campaign, request.put("claimDispatch", "SQL_INBOX"), 200);
        assertThat(fixed.path("claimRouteIssue").isNull()).isTrue();
        var active = admin.call("POST", campaign + "/publish", null, 200);
        assertThat(active.path("claimDispatch").asString()).isEqualTo("SQL_INBOX");
        assertThat(active.path("status").asString()).isEqualTo("ACTIVE");
        assertThat(
                        jdbc.queryForObject(
                                "SELECT COUNT(*) FROM claim_inbox_slots WHERE campaign_id=?",
                                Long.class,
                                id))
                .isEqualTo(4);
    }

    @Test
    void sqlDefaultPreservesExplicitRoutesAndOtherCampaignsOnDraftEdit() throws Exception {
        var admin = new SessionApi("http://127.0.0.1:" + port, "admin-demo", adminPassword);
        for (var body :
                List.of(
                        draft().put("claimEngineVersion", 1),
                        draft().put("claimEngineVersion", 2),
                        draft().put("claimDispatch", "BROKER"),
                        draft().put("claimMode", "DIRECT"),
                        draft().put("fulfillmentMode", "SUPPLIER")
                                .put("supplierId", "supplier")
                                .put("productCode", "coffee")
                                .put("contractVersion", "v1"))) {
            int version = body.path("claimEngineVersion").asInt(1);
            String id = admin.call("POST", "/api/admin/campaigns", body, 201).path("id").asString();
            body.remove("claimEngineVersion");
            body.remove("claimDispatch");
            var updated = admin.call("PUT", "/api/admin/campaigns/" + id, body, 200);
            assertThat(updated.path("claimDispatch").asString()).isEqualTo("BROKER");
            assertThat(updated.path("claimEngineVersion").asInt()).isEqualTo(version);
        }
    }

    private long publish(SessionApi admin) throws Exception {
        String id = admin.call("POST", "/api/admin/campaigns", draft(), 201).path("id").asString();
        var published = admin.call("POST", "/api/admin/campaigns/" + id + "/publish", null, 200);
        assertThat(published.path("claimEngineVersion").asInt()).isEqualTo(ClaimCommand.UNIT_POOL);
        assertThat(published.path("claimDispatch").asString()).isEqualTo("SQL_INBOX");
        return Long.parseLong(id);
    }

    private ObjectNode draft() {
        var now = Instant.now();
        return json.createObjectNode()
                .put("name", "本人等待领取")
                .put("totalStock", 4)
                .put("startAt", now.minusSeconds(1).toString())
                .put("endAt", now.plusSeconds(120).toString())
                .put("redeemEndAt", now.plusSeconds(240).toString())
                .put("storeId", testStoreId())
                .put("redeemableItem", "饮品")
                .put("usageRules", "到店兑换")
                .put("fulfillmentMode", "LOCAL")
                .put("claimMode", "QUEUED");
    }
}
