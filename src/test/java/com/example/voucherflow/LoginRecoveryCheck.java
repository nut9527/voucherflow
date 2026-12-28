package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.voucherflow.protection.RateLimitProperties;
import com.example.voucherflow.support.MySqlIntegrationTest;
import com.example.voucherflow.support.SessionApi;
import java.io.IOException;
import java.net.CookieManager;
import java.net.CookiePolicy;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.mysql.MySQLContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * 先打包主应用，再启动此专项。网关和两个 API 只监听本机，数据库、会话与限流窗口均为本轮独占。 同一组门店账号分别从同一地址和不同地址真实登录，另以顾客身份从普通入口登录、热门入口领券。
 */
@TestPropertySource(
        properties = {
            "server.address=127.0.0.1",
            "server.forward-headers-strategy=native",
            "server.tomcat.remoteip.internal-proxies=127.0.0.1/32",
            "voucherflow.rate-limit.enabled=true",
            "voucherflow.session-store=redis",
            "voucherflow.redis-session-atomic-touch=true",
            "voucherflow.inventory.unit-pool-publication-enabled=true",
            "voucherflow.messaging.inbox-route-enabled=true",
            "voucherflow.messaging.inbox-worker-enabled=true",
            "voucherflow.messaging.inbox-capacity-per-campaign=4"
        })
class LoginRecoveryCheck extends MySqlIntegrationTest {
    @TestConfiguration(proxyBeanMethods = false)
    static class Peers {
        @Bean
        @ServiceConnection(name = "redis")
        GenericContainer<?> redis() {
            return new GenericContainer<>("redis:7.4.2-alpine").withExposedPorts(6379);
        }
    }

    private static final int STAFF = 12;
    private static final String ORIGIN = "http://127.0.0.1:";
    private static final String LOGIN = "/api/auth/login";
    private static final String KEY = "vf:limit:login:";

    @Autowired private MySQLContainer mysql;

    @Autowired
    @Qualifier("redis")
    private GenericContainer<?> redis;

    @Autowired private StringRedisTemplate cache;
    @Autowired private RateLimitProperties limits;
    @Autowired private ObjectMapper json;

    @Value("${voucherflow.demo-users.user-password}")
    private String password;

    @Value("${voucherflow.demo-users.admin-password}")
    private String adminPassword;

    private String gateway;

    @Test
    @Timeout(190)
    void sharedStoreOpeningKeepsPerAccountAndSourceLimitsAndLogoutRevokesBothEntries()
            throws Exception {
        var jar = Path.of("target/voucherflow.jar");
        assertThat(jar)
                .as("Run Maven -DskipTests package before LoginRecoveryCheck")
                .isRegularFile();
        assertThat(Path.of("deploy/gateway/host.mjs"))
                .as("Node gateway requires host.mjs and server.mjs")
                .isRegularFile();
        int hot;
        try (var socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            hot = socket.getLocalPort();
        }
        try (var api = launchHot(jar, hot);
                var node = launchGateway(hot)) {
            gateway = ORIGIN + node.port();
            long store = testStoreId();
            for (int i = 0; i < STAFF; i++) {
                jdbc.update(
                        """
                        INSERT INTO users(username,password_hash,role,store_id)
                        SELECT ?,password_hash,'CLERK',? FROM users WHERE username='user-demo'
                        """,
                        "login-clerk-" + i,
                        store);
            }
            var same = opening(true);
            var different = opening(false);
            assertThat(same.success()).isEqualTo(STAFF);
            assertThat(same.limited()).isZero();
            assertThat(different.success()).isEqualTo(STAFF);
            assertThat(different.limited()).isZero();
            assertThat(cache.opsForValue().get(KEY + "127.0.0.2")).isEqualTo("12");
            for (int i = 0; i < STAFF; i++) {
                assertThat(cache.opsForValue().get(KEY + "127.0.0." + (10 + i))).isEqualTo("1");
            }
            // 同时验证 Tomcat 边界。绕过代理的非受信来源不能靠伪造转发头借用另一来源的额度。
            try (var direct = new Browser(ORIGIN + port, "127.0.0.99")) {
                var response = direct.login("user-demo", direct.csrf(), "127.0.0.2");
                assertThat(response.statusCode()).isEqualTo(200);
                assertThat(cache.opsForValue().get(KEY + "127.0.0.99")).isEqualTo("1");
            }
            var boundaries = checkBoundaries();
            crossEntry(store);
            var report = new LinkedHashMap<String, Object>();
            report.put("at", Instant.now().toString());
            report.put("limit", limits.loginLimit());
            report.put("accountLimit", limits.loginAccountLimit());
            report.put("windowSeconds", limits.loginWindow().toSeconds());
            report.put("sameSource", same);
            report.put("separateSources", different);
            report.put("boundaries", boundaries);
            report.put("untrustedForwardingIgnored", true);
            report.put("sessionRenewed", true);
            report.put("csrfRotated", true);
            report.put("hotClaimRecoveredAfterLogin", true);
            report.put("logoutRevokedBoth", true);
            var directory = Files.createDirectories(Path.of("target/login-recovery"));
            json.writerWithDefaultPrettyPrinter()
                    .writeValue(directory.resolve("result.json").toFile(), report);
        }
    }

    private record Login(int status, long millis) {}

    private record Sample(int attempts, int success, int limited, long successP95Ms) {}

    private Map<String, Object> checkBoundaries() throws Exception {
        assertThat(limits.loginLimit()).isEqualTo(30);
        assertThat(limits.loginAccountLimit()).isEqualTo(10);
        var address = "127.0.0.30";
        var sourceKey = KEY + address;
        try (var first = new Browser(gateway, address);
                var other = new Browser(gateway, address);
                var separate = new Browser(gateway, "127.0.0.31")) {
            data(first.login("login-clerk-0", first.csrf(), "192.0.2.1"), 200);
            // 独占测试库只预置窗口边界，随后通过真实网关验证限流、键的作用范围和恢复。
            var accountKeys = cache.keys(KEY + "{" + sourceKey + "}:*");
            assertThat(accountKeys).hasSize(1);
            var accountKey = accountKeys.iterator().next();
            assertThat(accountKey).doesNotContain("login-clerk");
            cache.opsForValue()
                    .set(
                            accountKey,
                            String.valueOf(limits.loginAccountLimit()),
                            limits.loginWindow());
            var account = first.login("  LOGIN-CLERK-0  ", first.csrf(), "192.0.2.2");
            checkLimited(account);
            assertThat(cache.opsForValue().get(sourceKey)).isEqualTo("1");
            data(other.login("login-clerk-1", other.csrf(), "192.0.2.3"), 200);
            data(separate.login("login-clerk-0", separate.csrf(), "192.0.2.4"), 200);
            cache.opsForValue()
                    .set(sourceKey, String.valueOf(limits.loginLimit()), limits.loginWindow());
            var source = first.login("login-clerk-2", first.csrf(), "192.0.2.5");
            checkLimited(source);
            assertThat(cache.keys(KEY + "{" + sourceKey + "}:*")).hasSize(2);
            cache.expire(sourceKey, Duration.ofMillis(100));
            cache.expire(accountKey, Duration.ofMillis(100));
            await().atMost(Duration.ofSeconds(5))
                    .until(() -> !cache.hasKey(sourceKey) && !cache.hasKey(accountKey));
            data(first.login("login-clerk-0", first.csrf(), "192.0.2.6"), 200);
            return Map.of(
                    "accountStatus",
                    account.statusCode(),
                    "sourceStatus",
                    source.statusCode(),
                    "otherAccountAllowed",
                    true,
                    "otherSourceAllowed",
                    true,
                    "afterExpiryAllowed",
                    true);
        }
    }

    private void checkLimited(HttpResponse<String> response) {
        assertThat(response.statusCode()).isEqualTo(429);
        assertThat(response.headers().firstValueAsLong("Retry-After").orElse(0)).isBetween(1L, 60L);
        assertThat(json.readTree(response.body()).path("code").asString())
                .isEqualTo("RATE_LIMITED");
    }

    private Sample opening(boolean shared) throws Exception {
        var gate = new CyclicBarrier(STAFF);
        var latencies = new ArrayList<Long>();
        int limited = 0;
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var results = new ArrayList<java.util.concurrent.Future<Login>>();
            for (int i = 0; i < STAFF; i++) {
                int index = i;
                results.add(
                        pool.submit(
                                () -> {
                                    try (var client =
                                            new Browser(
                                                    gateway,
                                                    "127.0.0." + (shared ? 2 : 10 + index))) {
                                        var token = client.csrf();
                                        gate.await(20, TimeUnit.SECONDS);
                                        long started = System.nanoTime();
                                        var response =
                                                client.login(
                                                        "login-clerk-" + index,
                                                        token,
                                                        "192.0.2." + (index + 1));
                                        long elapsed =
                                                TimeUnit.NANOSECONDS.toMillis(
                                                        System.nanoTime() - started);
                                        assertThat(response.headers().firstValue("X-VF-Route"))
                                                .contains("normal");
                                        if (response.statusCode() == 429) {
                                            assertThat(
                                                            response.headers()
                                                                    .firstValueAsLong("Retry-After")
                                                                    .orElse(0))
                                                    .isPositive();
                                        } else {
                                            assertThat(data(response, 200).path("role").asString())
                                                    .isEqualTo("CLERK");
                                        }
                                        return new Login(response.statusCode(), elapsed);
                                    }
                                }));
            }
            for (var result : results) {
                var login = result.get(55, TimeUnit.SECONDS);
                if (login.status() == 429) limited++;
                else latencies.add(login.millis());
            }
        }
        assertThat(latencies).isNotEmpty();
        latencies.sort(Long::compareTo);
        return new Sample(
                STAFF,
                latencies.size(),
                limited,
                latencies.get((int) Math.ceil(.95 * latencies.size()) - 1));
    }

    private void crossEntry(long store) throws Exception {
        var admin = new SessionApi(gateway, "admin-demo", adminPassword);
        var now = Instant.now();
        var draft =
                json.createObjectNode()
                        .put("name", "跨入口找回")
                        .put("totalStock", 1)
                        .put("startAt", now.minusSeconds(5).toString())
                        .put("endAt", now.plusSeconds(300).toString())
                        .put("redeemEndAt", now.plusSeconds(600).toString())
                        .put("storeId", store)
                        .put("redeemableItem", "饮品")
                        .put("usageRules", "到店兑换")
                        .put("fulfillmentMode", "LOCAL")
                        .put("claimMode", "QUEUED")
                        .put("claimEngineVersion", 2)
                        .put("claimDispatch", "SQL_INBOX");
        var id = admin.call("POST", "/api/admin/campaigns", draft, 201).path("id").asString();
        admin.call("POST", "/api/admin/campaigns/" + id + "/publish", null, 200);
        try (var user = new Browser(gateway, "127.0.0.3")) {
            var before = user.csrf();
            data(user.login("user-demo", before, "192.0.2.40"), 200);
            var token = user.csrf();
            var stale = user.post("/api/auth/logout", before);
            assertThat(stale.statusCode()).isEqualTo(403);
            assertThat(json.readTree(stale.body()).path("code").asString())
                    .isEqualTo("CSRF_INVALID");

            var cookie =
                    user.cookies.getCookieStore().getCookies().stream()
                            .filter(c -> c.getName().equals("SESSION"))
                            .findFirst()
                            .orElseThrow()
                            .getValue();
            String session =
                    "vf:session:sessions:"
                            + new String(
                                    Base64.getDecoder().decode(cookie), StandardCharsets.UTF_8);
            // 仅缩短本测试会话的 Redis 生存期，校验热门入口在登录跨进程后实际续期。
            assertThat(cache.expire(session, Duration.ofSeconds(30))).isTrue();
            var claim = user.post("/api/campaigns/" + id + "/claim", token);
            assertThat(claim.headers().firstValue("X-VF-Route")).contains("hot");
            var receipt = data(claim, 202);
            assertThat(cache.getExpire(session)).isGreaterThan(60L);
            String status = receipt.path("statusUrl").asString();
            assertThat(status)
                    .isEqualTo("/hot/api/me/claims/" + receipt.path("claimId").asString());
            TimeUnit.SECONDS.sleep(claim.headers().firstValueAsLong("Retry-After").orElseThrow());
            var view = data(user.get(status), 200);
            assertThat(view.path("claimId")).isEqualTo(receipt.path("claimId"));
            data(user.post("/api/auth/logout", token), 200);
            assertThat(cache.hasKey(session)).isFalse();
            // 显式重送登出前的 Cookie，避免仅验证浏览器本地删除了 Cookie。
            try (var old = HttpClient.newHttpClient()) {
                for (String path : new String[] {"/api/auth/me", status}) {
                    var request =
                            request(gateway + path)
                                    .header("Cookie", "SESSION=" + cookie)
                                    .GET()
                                    .build();
                    assertThat(old.send(request, BodyHandlers.discarding()).statusCode())
                            .isEqualTo(401);
                }
            }
            data(user.login("user-demo", user.csrf(), "192.0.2.41"), 200);
            var lookup = user.get("/api/me/claims/by-campaign/" + id);
            assertThat(lookup.headers().firstValue("X-VF-Route")).contains("hot");
            assertThat(data(lookup, 200).path("claimId")).isEqualTo(receipt.path("claimId"));
        }
    }

    private JsonNode data(HttpResponse<String> response, int expected) {
        assertThat(response.statusCode()).isEqualTo(expected);
        return json.readTree(response.body()).path("data");
    }

    private static HttpRequest.Builder request(String uri) {
        return HttpRequest.newBuilder(URI.create(uri)).timeout(Duration.ofSeconds(25));
    }

    private final class Browser implements AutoCloseable {
        private final CookieManager cookies = new CookieManager(null, CookiePolicy.ACCEPT_ALL);
        private final HttpClient http;
        private final String origin;

        Browser(String origin, String address) throws IOException {
            this.origin = origin;
            http =
                    HttpClient.newBuilder()
                            .localAddress(InetAddress.getByName(address))
                            .cookieHandler(cookies)
                            .build();
        }

        HttpResponse<String> get(String path) throws Exception {
            return http.send(request(origin + path).GET().build(), BodyHandlers.ofString());
        }

        String csrf() throws Exception {
            return data(get("/api/auth/csrf"), 200).path("token").asString();
        }

        HttpResponse<String> login(String user, String csrf, String untrusted) throws Exception {
            var form =
                    "username="
                            + URLEncoder.encode(user, StandardCharsets.UTF_8)
                            + "&password="
                            + URLEncoder.encode(password, StandardCharsets.UTF_8);
            return http.send(
                    request(origin + LOGIN)
                            .header("Content-Type", "application/x-www-form-urlencoded")
                            .header("X-CSRF-TOKEN", csrf)
                            .header("X-Forwarded-For", untrusted)
                            .header("Forwarded", "for=" + untrusted)
                            .header("X-Real-IP", untrusted)
                            .POST(HttpRequest.BodyPublishers.ofString(form))
                            .build(),
                    BodyHandlers.ofString());
        }

        HttpResponse<String> post(String path, String csrf) throws Exception {
            return http.send(
                    request(origin + path)
                            .header("X-CSRF-TOKEN", csrf)
                            .POST(HttpRequest.BodyPublishers.noBody())
                            .build(),
                    BodyHandlers.ofString());
        }

        @Override
        public void close() {
            http.close();
        }
    }

    private Peer launchHot(Path jar, int hot) throws Exception {
        var builder =
                new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-Duser.home=" + System.getProperty("user.home"),
                        "-Djava.io.tmpdir=" + System.getProperty("java.io.tmpdir"),
                        "-jar",
                        jar.toString(),
                        "--server.address=127.0.0.1",
                        "--server.port=" + hot,
                        "--server.servlet.session.cookie.secure=false",
                        "--server.forward-headers-strategy=native",
                        "--server.tomcat.remoteip.internal-proxies=127.0.0.1/32",
                        "--voucherflow.runtime.role=hot",
                        "--voucherflow.redis-session-atomic-touch=true",
                        "--voucherflow.demo-users.enabled=false");
        var env = builder.environment();
        env.keySet().removeIf(key -> key.startsWith("VF_") || key.startsWith("SPRING_"));
        env.put("VF_DB_HOST", mysql.getHost());
        env.put("VF_DB_PORT", mysql.getMappedPort(3306).toString());
        env.put("VF_DB_NAME", mysql.getDatabaseName());
        env.put("VF_DB_USER", mysql.getUsername());
        env.put("VF_DB_PASSWORD", mysql.getPassword());
        env.put("VF_REDIS_HOST", redis.getHost());
        env.put("VF_REDIS_PORT", redis.getMappedPort(6379).toString());
        env.put("VF_SESSION_STORE", "redis");
        env.put("VF_CLAIM_INBOX_PRODUCER_ENABLED", "true");
        env.put("VF_CLAIM_TICKET_SECRET", UUID.randomUUID().toString());
        env.put("VF_RATE_LIMIT_ENABLED", "true");
        var peer =
                new Peer(
                        builder.redirectOutput(ProcessBuilder.Redirect.DISCARD)
                                .redirectError(ProcessBuilder.Redirect.DISCARD)
                                .start(),
                        hot);
        try (var http = HttpClient.newHttpClient()) {
            await().atMost(Duration.ofSeconds(80))
                    .failFast("Hot API exited", () -> !peer.process().isAlive())
                    .ignoreExceptionsInstanceOf(IOException.class)
                    .until(
                            () ->
                                    http.send(
                                                            HttpRequest.newBuilder(
                                                                            URI.create(
                                                                                    ORIGIN
                                                                                            + hot
                                                                                            + "/actuator/health/readiness"))
                                                                    .timeout(Duration.ofSeconds(2))
                                                                    .GET()
                                                                    .build(),
                                                            BodyHandlers.discarding())
                                                    .statusCode()
                                            == 200);
            return peer;
        } catch (Throwable failure) {
            peer.close();
            throw failure;
        }
    }

    private Peer launchGateway(int hot) throws Exception {
        var process =
                new ProcessBuilder(
                                "node",
                                "deploy/gateway/host.mjs",
                                "--bench",
                                Integer.toString(port),
                                Integer.toString(hot))
                        .redirectError(ProcessBuilder.Redirect.DISCARD)
                        .start();
        try {
            var input = process.inputReader();
            await().atMost(Duration.ofSeconds(10)).until(() -> input.ready() || !process.isAlive());
            String line = input.readLine();
            assertThat(line).startsWith("VF_HOST_GATEWAY_READY ");
            return new Peer(process, Integer.parseInt(line.substring(line.lastIndexOf(' ') + 1)));
        } catch (Throwable failure) {
            process.destroyForcibly();
            throw failure;
        }
    }

    private record Peer(Process process, int port) implements AutoCloseable {
        @Override
        public void close() throws Exception {
            process.destroy();
            if (!process.waitFor(5, TimeUnit.SECONDS))
                process.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
        }
    }
}
