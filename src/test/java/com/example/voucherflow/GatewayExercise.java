package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.CookieManager;
import java.net.CookiePolicy;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** Runs after the measured window, only on disposable Compose peers and fixture accounts. */
final class GatewayExercise implements AutoCloseable {
    private final HttpClient http =
            HttpClient.newBuilder()
                    .cookieHandler(new CookieManager(null, CookiePolicy.ACCEPT_ALL))
                    .build();
    private final ObjectMapper json;
    private final String base;
    private String csrf;

    private GatewayExercise(int port, ObjectMapper json) {
        base = "http://127.0.0.1:" + port;
        this.json = json;
    }

    static Map<String, Object> run(
            DeployedPeers peers,
            JdbcTemplate jdbc,
            ObjectMapper json,
            long campaign,
            long store,
            long redemptionFixture,
            java.util.List<QueuedClaimLoadCheck.Coupon> reserved)
            throws Exception {
        String password = UUID.randomUUID().toString();
        String hash = new BCryptPasswordEncoder().encode(password);
        jdbc.update(
                "INSERT INTO users(username,password_hash,role,store_id) VALUES "
                        + "('gateway-user',?,'USER',NULL),('gateway-next',?,'USER',NULL),('gateway-clerk',?,'CLERK',?)",
                hash,
                hash,
                hash,
                store);
        try (var user = new GatewayExercise(peers.gatewayPort(), json);
                var next = new GatewayExercise(peers.gatewayPort(), json);
                var clerk = new GatewayExercise(peers.gatewayPort(), json)) {
            user.login("gateway-user", password);
            next.login("gateway-next", password);
            clerk.login("gateway-clerk", password);
            String submit = "/api/campaigns/" + campaign + "/claim";
            String legacyRoute = peers.nginxGateway() ? "normal" : "hot";
            var receipt = user.call(submit, "", null, legacyRoute, 202);
            String ticket = receipt.path("ticket").asString();
            String old = "/api/me/claims/" + receipt.path("claimId").asString();
            String status = receipt.path("statusUrl").asString();
            assertThat(status).isEqualTo("/hot" + old);
            var view =
                    user.call(
                            receipt.path("resultWaitUrl").asString() + "?includeVoucher=true",
                            null,
                            ticket,
                            "hot",
                            200);
            assertThat(view.path("status").asString()).isEqualTo("FULFILLED");
            String code = view.path("voucher").path("redemptionCode").asString();
            assertThat(code).isNotBlank();
            var legacy = user.call(old + "?includeVoucher=true", null, ticket, legacyRoute, 200);
            assertThat(code.equals(legacy.path("voucher").path("redemptionCode").asString()))
                    .isTrue();
            peers.stopHotForRecoveryCheck();
            var evidence = new java.util.LinkedHashMap<String, Object>();
            evidence.put("oldTicketVerified", true);
            if (peers.separateResults()) {
                var isolated = user.call(status + "?includeVoucher=true", null, ticket, "hot", 200);
                assertThat(code.equals(isolated.path("voucher").path("redemptionCode").asString()))
                        .isTrue();
                evidence.put("isolatedRead", 200);
                peers.stopResultsForRecoveryCheck();
            }
            long recoveryStart = System.nanoTime();
            var recovered =
                    user.call(status + "?includeVoucher=true", null, ticket, "recovery", 200);
            long recoveryMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - recoveryStart);
            assertThat(code.equals(recovered.path("voucher").path("redemptionCode").asString()))
                    .isTrue();
            long lookupStart = System.nanoTime();
            var found =
                    user.call(
                            "/api/me/claims/by-campaign/" + campaign + "?includeVoucher=true",
                            null,
                            null,
                            "recovery",
                            200);
            evidence.put(
                    "campaignRecoveryMs",
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - lookupStart));
            assertThat(code.equals(found.path("voucher").path("redemptionCode").asString()))
                    .isTrue();
            next.call(peers.nginxGateway() ? "/hot" + submit : submit, "", null, "hot", 503);
            var codes = new java.util.ArrayList<String>();
            codes.add(code);
            reserved.forEach(v -> codes.add(v.code()));
            var latencies = new java.util.ArrayList<Long>();
            long start = System.nanoTime();
            for (int i = 0; i < codes.size(); i++) {
                long planned = start + TimeUnit.MILLISECONDS.toNanos(i * 100L);
                TimeUnit.NANOSECONDS.sleep(planned - System.nanoTime());
                clerk.call(
                        "/api/clerk/redemptions",
                        json.writeValueAsString(Map.of("code", codes.get(i))),
                        null,
                        "normal",
                        200);
                latencies.add(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - planned));
            }
            var timing = ClaimDeliveryEvidence.Latencies.of(latencies);
            assertThat(
                            jdbc.queryForObject(
                                    "SELECT COUNT(*) FROM user_vouchers WHERE campaign_id=?",
                                    Long.class,
                                    campaign))
                    .isOne();
            assertThat(
                            jdbc.queryForObject(
                                    "SELECT COUNT(*) FROM redemption_records r JOIN user_vouchers v "
                                            + "ON r.voucher_id=v.id WHERE v.campaign_id IN (?,?)",
                                    Long.class,
                                    campaign,
                                    redemptionFixture))
                    .isEqualTo((long) codes.size());
            evidence.putAll(
                    Map.of(
                            "logins",
                            3,
                            "claim",
                            202,
                            "oldUrl",
                            200,
                            "recoveryReads",
                            2,
                            "recoveryMs",
                            recoveryMs,
                            "blockedPost",
                            503,
                            "redemptions",
                            codes.size(),
                            "redeemP95Ms",
                            timing.p95Ms(),
                            "redeemP99Ms",
                            timing.p99Ms()));
            return evidence;
        }
    }

    private void login(String name, String password) throws Exception {
        csrf = call("/api/auth/csrf", null, null, "normal", 200).path("token").asString();
        call("/api/auth/login", "username=" + name + "&password=" + password, null, "normal", 200);
        csrf = call("/api/auth/csrf", null, null, "normal", 200).path("token").asString();
    }

    private JsonNode call(String path, String body, String ticket, String route, int expected)
            throws Exception {
        var request =
                HttpRequest.newBuilder(URI.create(base + path)).timeout(Duration.ofSeconds(12));
        if (ticket != null) request.header("X-Claim-Ticket", ticket);
        if (body != null)
            request.header("X-CSRF-TOKEN", csrf)
                    .header(
                            "Content-Type",
                            path.equals("/api/auth/login")
                                    ? "application/x-www-form-urlencoded"
                                    : "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body));
        var reply = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        assertThat(reply.statusCode()).as("gateway %s", path).isEqualTo(expected);
        assertThat(reply.headers().firstValue("X-VF-Route")).contains(route);
        return json.readTree(reply.body()).path("data");
    }

    @Override
    public void close() {
        http.close();
    }
}
