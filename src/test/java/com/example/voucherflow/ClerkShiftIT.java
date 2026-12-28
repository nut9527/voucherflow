package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.example.voucherflow.support.MySqlIntegrationTest;
import com.example.voucherflow.support.SessionApi;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import tools.jackson.databind.JsonNode;

/** 使用登录前后不变的店员会话，验证门店交接、撤权和核销回执的历史归属。 */
class ClerkShiftIT extends MySqlIntegrationTest {
    private static final String STORES = "/api/admin/stores";
    private static final String REDEEM = "/api/clerk/redemptions";

    @Value("${voucherflow.demo-users.user-password}")
    private String userPassword;

    @Value("${voucherflow.demo-users.admin-password}")
    private String adminPassword;

    private String base;
    private SessionApi admin;
    private Instant start;
    private Instant end;

    private record Clerk(String id, String username, SessionApi session) {}

    @BeforeEach
    void login() throws Exception {
        base = "http://127.0.0.1:" + port;
        admin = new SessionApi(base, "admin-demo", adminPassword);
        start = Instant.now().minusSeconds(60);
        end = start.plusSeconds(3600);
    }

    @Test
    void oldSessionLosesOriginalStoreAndCannotRedeemAfterDisable(
            @Autowired WebApplicationContext web) throws Exception {
        long first = testStoreId();
        long second = store();
        var owner = new SessionApi(base, "user-demo", userPassword);
        var clerk = clerk(first);
        var session = clerk.session();
        var one = issue(owner, first);
        var two = issue(owner, second);
        var receipt = session.call("POST", REDEEM, one, 200);
        String firstPath = STORES + "/" + first + "/clerks/" + clerk.id();
        String secondPath = STORES + "/" + second + "/clerks/" + clerk.id();
        String audit = "/api/admin/clerks/" + clerk.id() + "/audit";
        String original = shift(first, start, end);
        String destination = shift(second, start, end);
        session.call("GET", destination, null, 403);
        session.call("POST", REDEEM, two, 403);
        session.call("GET", audit, null, 403);
        session.call("POST", firstPath + "/disable", Map.of("reason", "越权"), 403);
        owner.call("GET", original, null, 403);
        admin.call(
                "POST",
                firstPath + "/transfer",
                Map.of("targetStoreId", first, "reason", "原店"),
                400);
        admin.call("POST", firstPath + "/disable", Map.of("reason", "   "), 400);

        var transfer =
                admin.call(
                        "POST",
                        firstPath + "/transfer",
                        Map.of("targetStoreId", second, "reason", "接替晚班"),
                        200);
        assertThat(transfer.path("action").asString()).isEqualTo("TRANSFER");
        assertThat(transfer.path("fromStoreId").asString()).isEqualTo(Long.toString(first));
        assertThat(transfer.path("toStoreId").asString()).isEqualTo(Long.toString(second));
        assertThat(transfer.path("reason").asString()).isEqualTo("接替晚班");
        assertThat(transfer.path("operatorId"))
                .isEqualTo(admin.call("GET", "/api/auth/me", null, 200).path("userId"));
        session.call("GET", original, null, 403);
        session.call("POST", REDEEM, one, 403);
        admin.call("POST", firstPath + "/disable", Map.of("reason", "旧门店操作"), 409);
        var historical =
                admin.call(
                        "GET",
                        STORES + "/" + first + "/redemptions?from=" + start + "&until=" + end,
                        null,
                        200);
        assertThat(historical.path("total").asLong()).isOne();
        assertSameReceipt(receipt, historical.path("items").get(0));
        assertThat(session.call("GET", destination, null, 200).path("total").asLong()).isZero();
        session.call("POST", REDEEM, two, 200);
        var unused = issue(owner, second);
        var disable = admin.call("POST", secondPath + "/disable", Map.of("reason", "离职"), 200);
        assertThat(disable.path("action").asString()).isEqualTo("DISABLE");
        assertThat(disable.path("fromStoreId").asString()).isEqualTo(Long.toString(second));
        assertThat(disable.path("toStoreId").isNull()).isTrue();
        session.call("POST", REDEEM, unused, 403);
        session.call("POST", REDEEM, two, 403);
        session.call("GET", destination, null, 403);
        admin.call("POST", secondPath + "/disable", Map.of("reason", "重复停用"), 409);
        var log = admin.call("GET", audit, null, 200).path("items");
        assertThat(log.size()).isEqualTo(2);
        assertThat(log.get(0)).isEqualTo(transfer);
        assertThat(log.get(1)).isEqualTo(disable);
        MockMvcBuilders.webAppContextSetup(web)
                .apply(springSecurity())
                .build()
                .perform(
                        post("/api/auth/login")
                                .with(csrf())
                                .param("username", clerk.username())
                                .param("password", userPassword))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("BAD_CREDENTIALS"));
    }

    @Test
    void concurrentScansAndRetriesCountOnceInHalfOpenShiftAndPaginateByReceipt() throws Exception {
        long store = testStoreId();
        var one = clerk(store);
        var two = clerk(store);
        var owner = new SessionApi(base, "user-demo", userPassword);
        var code = issue(owner, store);
        var ready = new CyclicBarrier(2);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var concurrent =
                    executor.submit(
                            () -> {
                                ready.await(10, TimeUnit.SECONDS);
                                return two.session().call("POST", REDEEM, code, 200);
                            });
            ready.await(10, TimeUnit.SECONDS);
            var a = one.session().call("POST", REDEEM, code, 200);
            var b = concurrent.get(15, TimeUnit.SECONDS);
            assertThat(a.path("replayed").asBoolean()).isNotEqualTo(b.path("replayed").asBoolean());
            assertSameReceipt(a, b);
            assertThat(a.path("operatorId").asString())
                    .isEqualTo(a.path("replayed").asBoolean() ? two.id() : one.id());
            var retry = one.session().call("POST", REDEEM, code, 200);
            assertThat(retry.path("replayed").asBoolean()).isTrue();
            assertSameReceipt(a, retry);
            var at = Instant.parse(a.path("createdAt").asString());
            var old = one.session().call("GET", shift(store, start, at), null, 200);
            assertThat(old.path("total").asLong()).isZero();
            var exact = one.session().call("GET", shift(store, at, at.plusNanos(1)), null, 200);
            assertThat(exact.path("total").asLong()).isOne();
            assertSameReceipt(a, exact.path("items").get(0));
            var other = two.session().call("POST", REDEEM, issue(owner, store), 200);
            String url = shift(store, start, end) + "&size=1";
            var page = one.session().call("GET", url, null, 200);
            assertThat(page.path("total").asLong()).isEqualTo(2);
            assertThat(page.path("items").size()).isOne();
            assertThat(page.path("nextCursor")).isEqualTo(a.path("id"));
            assertSameReceipt(a, page.path("items").get(0));
            var next =
                    one.session()
                            .call(
                                    "GET",
                                    url + "&afterId=" + page.path("nextCursor").asString(),
                                    null,
                                    200);
            assertThat(next.path("total").asLong()).isEqualTo(2);
            assertThat(next.path("nextCursor").isNull()).isTrue();
            assertSameReceipt(other, next.path("items").get(0));
            one.session().call("GET", shift(store, at, at), null, 400);
            one.session().call("GET", shift(store, start, end) + "&size=101", null, 400);
        }
    }

    @Test
    void concurrentAdministrationFromSameStoreCommitsOnlyOneChange() throws Exception {
        long store = testStoreId();
        var clerk = clerk(store);
        var other = new SessionApi(base, "admin-demo", adminPassword);
        String path = STORES + "/" + store + "/clerks/" + clerk.id();
        var transfer = Map.of("targetStoreId", store(), "reason", "跨店支援");
        var ready = new CyclicBarrier(2);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var competing =
                    executor.submit(
                            () -> {
                                ready.await(10, TimeUnit.SECONDS);
                                return other.exchange(
                                        "POST",
                                        path + "/transfer",
                                        transfer,
                                        Map.of(),
                                        BodyHandlers.discarding());
                            });
            ready.await(10, TimeUnit.SECONDS);
            var disable =
                    admin.exchange(
                            "POST",
                            path + "/disable",
                            Map.of("reason", "离职"),
                            Map.of(),
                            BodyHandlers.discarding());
            assertThat(
                            new int[] {
                                disable.statusCode(),
                                competing.get(15, TimeUnit.SECONDS).statusCode()
                            })
                    .containsExactlyInAnyOrder(200, 409);
            var audit = admin.call("GET", "/api/admin/clerks/" + clerk.id() + "/audit", null, 200);
            assertThat(audit.path("items").size()).isOne();
            assertThat(audit.path("items").get(0).path("action").asString())
                    .isEqualTo(disable.statusCode() == 200 ? "DISABLE" : "TRANSFER");
            clerk.session().call("GET", shift(store, start, end), null, 403);
        }
    }

    private static void assertSameReceipt(JsonNode first, JsonNode next) {
        for (var field : new String[] {"id", "voucherId", "operatorId", "createdAt", "storeId"}) {
            assertThat(next.path(field)).isEqualTo(first.path(field));
        }
        assertThat(next.has("redemptionCode")).isFalse();
        assertThat(next.has("userId")).isFalse();
    }

    private static String shift(long store, Instant from, Instant until) {
        return REDEEM + "?storeId=" + store + "&from=" + from + "&until=" + until;
    }

    private Clerk clerk(long store) throws Exception {
        String username = "shift-" + UUID.randomUUID();
        var created =
                admin.call(
                        "POST",
                        STORES + "/" + store + "/clerks",
                        Map.of("username", username, "password", userPassword),
                        201);
        return new Clerk(
                created.path("id").asString(),
                username,
                new SessionApi(base, username, userPassword));
    }

    private long store() throws Exception {
        return admin.call("POST", STORES, Map.of("name", "调入门店"), 201).path("id").asLong();
    }

    private Map<String, String> issue(SessionApi owner, long store) throws Exception {
        var draft =
                Map.of(
                        "name",
                        "交班验收",
                        "totalStock",
                        2,
                        "startAt",
                        start.toString(),
                        "endAt",
                        end.toString(),
                        "redeemEndAt",
                        end.plusSeconds(60).toString(),
                        "storeId",
                        store,
                        "redeemableItem",
                        "饮品",
                        "usageRules",
                        "到店兑换",
                        "fulfillmentMode",
                        "LOCAL");
        var id = admin.call("POST", "/api/admin/campaigns", draft, 201).path("id").asString();
        admin.call("POST", "/api/admin/campaigns/" + id + "/publish", null, 200);
        var claim = owner.call("POST", "/api/campaigns/" + id + "/claim", null, 201);
        var voucher =
                owner.call(
                        "GET", "/api/me/vouchers/" + claim.path("voucherId").asString(), null, 200);
        return Map.of("code", voucher.path("redemptionCode").asString());
    }
}
