package com.example.vfsupplier;

import static org.assertj.core.api.Assertions.*;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;
import tools.jackson.databind.ObjectMapper;

/** 使用真实 HTTP 与 MySQL 验证幂等发放、响应丢失恢复和协议状态语义。 */
@Testcontainers
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
            "supplier.api-token=test-only-supplier-api-token",
            "supplier.callback-secret=test-only-supplier-callback-secret",
            "supplier.faults-enabled=true"
        })
class SupplierContractIT {
    @Container static final MySQLContainer database = new MySQLContainer("mysql:8.4.8");

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry properties) {
        properties.add("spring.datasource.url", database::getJdbcUrl);
        properties.add("spring.datasource.username", database::getUsername);
        properties.add("spring.datasource.password", database::getPassword);
    }

    @LocalServerPort int port;
    @Autowired JdbcTemplate jdbc;
    @Autowired ObjectMapper json;
    @Autowired DemoFaults faults;
    final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();

    // 暂停外发回调，使断言聚焦于发放接口及已持久化的回调任务。
    @BeforeEach
    void pauseCallbacks() {
        faults.set(false, true);
    }

    @Test
    void sameRequestSameParametersAndQueryReturnOnePersistedVoucher() throws Exception {
        var request =
                new SupplierDtos.IssueRequest(UUID.randomUUID().toString(), "course", "subject");
        var first = issue(request);
        var second = issue(request);
        assertThat(first.statusCode()).isEqualTo(200);
        assertThat(second.body()).isEqualTo(first.body());
        assertThat(query(request.requestNo()).body()).isEqualTo(first.body());
        assertThat(
                        jdbc.queryForObject(
                                "SELECT COUNT(*) FROM supplier_vouchers WHERE request_no=?",
                                Long.class,
                                request.requestNo()))
                .isEqualTo(1);
        assertThat(
                        jdbc.queryForObject(
                                "SELECT COUNT(*) FROM callback_jobs WHERE request_no=?",
                                Long.class,
                                request.requestNo()))
                .isEqualTo(2);
        assertThat(
                        issue(
                                        new SupplierDtos.IssueRequest(
                                                request.requestNo(), "other", "subject"))
                                .statusCode())
                .isEqualTo(409);
    }

    // HTTP 返回失败并不代表发放失败，查单和重试仍应得到同一张券。
    @Test
    void commitThenLostResponseIsRecoverableByHttpQuery() throws Exception {
        faults.set(true, true);
        var request =
                new SupplierDtos.IssueRequest(UUID.randomUUID().toString(), "course", "subject");
        assertThat(issue(request).statusCode()).isEqualTo(503);
        var recovered =
                json.readValue(query(request.requestNo()).body(), SupplierDtos.Result.class);
        assertThat(recovered.status()).isEqualTo("SUCCEEDED");
        assertThat(recovered.voucherRef()).isNotBlank();
        assertThat(issue(request).statusCode()).isEqualTo(200);
        assertThat(
                        jdbc.queryForObject(
                                "SELECT COUNT(*) FROM supplier_vouchers WHERE request_no=?",
                                Long.class,
                                request.requestNo()))
                .isEqualTo(1);
    }

    // 多线程提交同一请求，验证唯一约束与行锁共同保证只发放一次。
    @Test
    void concurrentDuplicateHasOneEffect() throws Exception {
        var request =
                new SupplierDtos.IssueRequest(UUID.randomUUID().toString(), "course", "subject");
        try (var executor = Executors.newFixedThreadPool(8)) {
            var futures = new java.util.ArrayList<java.util.concurrent.Future<Integer>>();
            for (int i = 0; i < 16; i++)
                futures.add(executor.submit(() -> issue(request).statusCode()));
            for (var result : futures)
                assertThat(result.get(20, java.util.concurrent.TimeUnit.SECONDS)).isEqualTo(200);
        }
        assertThat(
                        jdbc.queryForObject(
                                "SELECT COUNT(*) FROM supplier_vouchers WHERE request_no=?",
                                Long.class,
                                request.requestNo()))
                .isEqualTo(1);
    }

    @Test
    void rejectionNeverCreatesVoucherAndMissingIsNotRejected() throws Exception {
        var request =
                new SupplierDtos.IssueRequest(UUID.randomUUID().toString(), "reject", "subject");
        assertThat(json.readValue(issue(request).body(), SupplierDtos.Result.class).status())
                .isEqualTo("REJECTED");
        assertThat(
                        jdbc.queryForObject(
                                "SELECT COUNT(*) FROM supplier_vouchers WHERE request_no=?",
                                Long.class,
                                request.requestNo()))
                .isZero();
        assertThat(
                        json.readValue(
                                        query(UUID.randomUUID().toString()).body(),
                                        SupplierDtos.Result.class)
                                .status())
                .isEqualTo("NOT_FOUND");
    }

    @Test
    void authenticationRequired() throws Exception {
        var response =
                http.send(
                        HttpRequest.newBuilder(URI.create(url() + "/supplier/fulfillments/missing"))
                                .GET()
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(401);
    }

    @Test
    void concurrentStatementReadersShareOneFrozenSnapshotAndChecksum() throws Exception {
        long from = Instant.parse("2023-03-01T00:00:00Z").toEpochMilli();
        long until = from + 1000;
        var id = UUID.randomUUID();
        var rejected = historicalRequest("0", "reject", from);
        var granted = historicalRequest("1", "课程", until - 1);
        historicalRequest("2", "reject", until);
        historicalRequest("3", "reject", from - 1);
        SupplierDtos.Statement first;
        try (var executor = Executors.newFixedThreadPool(2)) {
            var a = executor.submit(() -> statement(id, from, until, 0, 1));
            var b = executor.submit(() -> statement(id, from, until, 0, 1));
            var response = a.get(15, java.util.concurrent.TimeUnit.SECONDS);
            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(b.get(15, java.util.concurrent.TimeUnit.SECONDS).body())
                    .isEqualTo(response.body());
            first = json.readValue(response.body(), SupplierDtos.Statement.class);
        }
        assertThat(first.batchId()).isEqualTo(id.toString());
        assertThat(first.totalRows()).isEqualTo(2);
        assertThat(first.rows())
                .containsExactly(
                        new SupplierDtos.StatementLine(
                                1, rejected.requestNo(), "reject", "subject", "REJECTED", 2, null));
        // 冻结后，账期内补录的新请求与实时凭证变化都不能改写后续页。
        historicalRequest("4", "reject", from + 2);
        jdbc.update(
                "UPDATE supplier_vouchers SET voucher_ref=? WHERE request_no=?",
                UUID.randomUUID().toString(),
                granted.requestNo());
        var second =
                json.readValue(
                        statement(id, from, until, 1, 100).body(), SupplierDtos.Statement.class);
        assertThat(second.rows())
                .containsExactly(
                        new SupplierDtos.StatementLine(
                                2,
                                granted.requestNo(),
                                "课程",
                                "subject",
                                "SUCCEEDED",
                                2,
                                granted.voucherRef()));
        String seed =
                Protocol.fingerprint(id.toString(), Long.toString(from), Long.toString(until));
        String partial =
                Protocol.fingerprint(
                        seed,
                        "1",
                        rejected.requestNo(),
                        "reject",
                        "subject",
                        "REJECTED",
                        "2",
                        null);
        assertThat(first.checksum())
                .isEqualTo(second.checksum())
                .isEqualTo(
                        Protocol.fingerprint(
                                partial,
                                "2",
                                granted.requestNo(),
                                "课程",
                                "subject",
                                "SUCCEEDED",
                                "2",
                                granted.voucherRef()));
        assertThat(statement(id, from, until + 1, 0, 1).statusCode()).isEqualTo(409);
        assertThat(statement(id, from, until, 3, 1).statusCode()).isEqualTo(400);
        var fresh =
                json.readValue(
                        statement(UUID.randomUUID(), from, until, 0, 10).body(),
                        SupplierDtos.Statement.class);
        assertThat(fresh.totalRows()).isEqualTo(3);
        assertThat(fresh.rows().get(1).voucherRef()).isNotEqualTo(granted.voucherRef());
    }

    @Test
    void statementValidatesAuthorizationBoundsAndEmptyBatch() throws Exception {
        var id = UUID.randomUUID();
        var unauthorized =
                HttpRequest.newBuilder(
                                URI.create(
                                        url()
                                                + "/supplier/statements/"
                                                + id
                                                + "?fromMs=0&untilMs=1&afterLine=0&limit=1"))
                        .GET()
                        .build();
        assertThat(http.send(unauthorized, HttpResponse.BodyHandlers.discarding()).statusCode())
                .isEqualTo(401);
        assertThat(statement(id, 0, 0, 0, 10).statusCode()).isEqualTo(400);
        assertThat(statement(id, 0, Duration.ofDays(32).toMillis(), 0, 10).statusCode())
                .isEqualTo(400);
        long later = System.currentTimeMillis() + 60_000;
        assertThat(statement(id, later, later + 1, 0, 10).statusCode()).isEqualTo(400);
        assertThat(statement(id, 0, 1, -1, 10).statusCode()).isEqualTo(400);
        assertThat(statement(id, 0, 1, 0, 101).statusCode()).isEqualTo(400);
        assertThat(statement(id, 0, 1, 0, 0).statusCode()).isEqualTo(400);
        assertThat(statement(id, 0, 1, 1, 10).statusCode()).isEqualTo(400);
        // 无效的首个游标整体回滚，批次号尚未占用。
        var empty = json.readValue(statement(id, 0, 2, 0, 10).body(), SupplierDtos.Statement.class);
        assertThat(empty.totalRows()).isZero();
        assertThat(empty.rows()).isEmpty();
        assertThat(empty.checksum()).isEqualTo(Protocol.fingerprint(id.toString(), "0", "2"));
    }

    private SupplierDtos.Result historicalRequest(String prefix, String product, long createdAt)
            throws Exception {
        String requestNo = prefix + UUID.randomUUID().toString().substring(1);
        var result = issue(new SupplierDtos.IssueRequest(requestNo, product, "subject"));
        assertThat(result.statusCode()).isEqualTo(200);
        jdbc.update(
                "UPDATE supplier_requests SET created_at=? WHERE request_no=?",
                LocalDateTime.ofInstant(Instant.ofEpochMilli(createdAt), ZoneOffset.UTC),
                requestNo);
        return json.readValue(result.body(), SupplierDtos.Result.class);
    }

    private HttpResponse<String> statement(UUID id, long from, long until, long after, int limit)
            throws Exception {
        String path =
                "/supplier/statements/%s?fromMs=%d&untilMs=%d&afterLine=%d&limit=%d"
                        .formatted(id, from, until, after, limit);
        return http.send(
                HttpRequest.newBuilder(URI.create(url() + path))
                        .timeout(Duration.ofSeconds(10))
                        .header("Authorization", "Bearer test-only-supplier-api-token")
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private String url() {
        return "http://127.0.0.1:" + port;
    }

    private HttpResponse<String> issue(SupplierDtos.IssueRequest request) throws Exception {
        return http.send(
                HttpRequest.newBuilder(URI.create(url() + "/supplier/fulfillments"))
                        .timeout(Duration.ofSeconds(10))
                        .header("Authorization", "Bearer test-only-supplier-api-token")
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(request)))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> query(String id) throws Exception {
        return http.send(
                HttpRequest.newBuilder(URI.create(url() + "/supplier/fulfillments/" + id))
                        .timeout(Duration.ofSeconds(10))
                        .header("Authorization", "Bearer test-only-supplier-api-token")
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }
}
