package com.example.voucherflow;

import static org.assertj.core.api.Assertions.*;

import com.example.voucherflow.fulfillment.FulfillmentProperties;
import com.example.voucherflow.fulfillment.supplier.HttpSupplierClient;
import com.example.voucherflow.fulfillment.supplier.SupplierProtocol;
import com.example.voucherflow.fulfillment.supplier.SupplierStatementPage;
import com.example.voucherflow.fulfillment.supplier.SupplierStatementPage.Row;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/** 验证供应商响应归属、分页、整体超时及反序列化前的大小限制。 */
class SupplierHttpClientTest {
    @Test
    void onlyMatchingNotFoundMayUseTheOriginalRequestFields() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var response = new AtomicReference<SupplierProtocol.Result>();
        var json = JsonMapper.builder().build();
        server.createContext(
                "/supplier/fulfillments",
                exchange -> {
                    try (exchange) {
                        byte[] body = json.writeValueAsBytes(response.get());
                        exchange.sendResponseHeaders(200, body.length);
                        exchange.getResponseBody().write(body);
                    }
                });
        server.start();
        try (var client = client(server)) {
            var a = request();
            String b = request().requestNo();
            for (var invalid :
                    List.of(
                            new SupplierProtocol.Result(b, null, null, "NOT_FOUND", null, null),
                            new SupplierProtocol.Result(null, null, null, "NOT_FOUND", null, null),
                            new SupplierProtocol.Result(
                                    a.requestNo(), "other", null, "NOT_FOUND", null, null),
                            new SupplierProtocol.Result(
                                    b, a.productCode(), a.subjectRef(), "REJECTED", 1L, null))) {
                response.set(invalid);
                assertThatThrownBy(() -> client.call(a, "QUERY"))
                        .isInstanceOf(HttpSupplierClient.Unavailable.class)
                        .hasCauseInstanceOf(IllegalArgumentException.class);
            }
            response.set(
                    new SupplierProtocol.Result(
                            a.requestNo(), null, null, "NOT_FOUND", null, null));
            assertThat(client.call(a, "QUERY"))
                    .isEqualTo(
                            new SupplierProtocol.Result(
                                    a.requestNo(),
                                    a.productCode(),
                                    a.subjectRef(),
                                    "NOT_FOUND",
                                    null,
                                    null));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void statementUsesAuthenticatedPagingAndRetainsRepeatedRequestNumbers() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var batch = UUID.randomUUID().toString();
        var same = request().requestNo();
        var product = "课程".repeat(32);
        var rows =
                IntStream.rangeClosed(1, 100)
                        .mapToObj(i -> new Row(i, same, product, "subject", "ACCEPTED", 1L, null))
                        .toList();
        String checksum = SupplierStatementPage.seed(batch, 100, 200);
        for (var row : rows) checksum = row.extend(checksum);
        var page = new SupplierStatementPage(batch, 100, 200, rows.size(), checksum, rows);
        byte[] body = JsonMapper.builder().build().writeValueAsBytes(page);
        assertThat(body.length).isGreaterThan(16384);
        var path = new AtomicReference<String>();
        server.createContext(
                "/supplier/statements/",
                exchange -> {
                    try (exchange) {
                        if (!"Bearer test-token"
                                .equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                            exchange.sendResponseHeaders(401, -1);
                            return;
                        }
                        path.set(exchange.getRequestURI().toString());
                        exchange.sendResponseHeaders(200, body.length);
                        exchange.getResponseBody().write(body);
                    }
                });
        server.start();
        try (var client = client(server)) {
            assertThat(client.statement(batch, 100, 200, 0, 100)).isEqualTo(page);
            assertThat(path.get())
                    .isEqualTo(
                            "/supplier/statements/"
                                    + batch
                                    + "?fromMs=100&untilMs=200&afterLine=0&limit=100");
            assertThatThrownBy(() -> client.statement(batch, 100, 200, 1, 100))
                    .isInstanceOf(HttpSupplierClient.Unavailable.class);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void entireBodyReadHasDeadlineAfterHeadersArrive() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var executor = Executors.newSingleThreadExecutor();
        server.setExecutor(executor);
        server.createContext(
                "/supplier/fulfillments/",
                exchange -> {
                    exchange.sendResponseHeaders(200, 100);
                    exchange.getResponseBody().write('{');
                    exchange.getResponseBody().flush();
                    try {
                        new java.util.concurrent.CountDownLatch(1).await(8, TimeUnit.SECONDS);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        try (var client = client(server)) {
            long start = System.nanoTime();
            assertThatThrownBy(() -> client.call(request(), "QUERY"))
                    .isInstanceOf(HttpSupplierClient.Unavailable.class);
            assertThat(Duration.ofNanos(System.nanoTime() - start))
                    .isLessThan(Duration.ofSeconds(7));
        } finally {
            server.stop(0);
            executor.shutdownNow();
        }
    }

    @Test
    void oversizedBodyIsRejectedBeforeDeserialization() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/supplier/fulfillments/",
                exchange -> {
                    byte[] bytes = new byte[20000];
                    exchange.sendResponseHeaders(200, bytes.length);
                    try {
                        exchange.getResponseBody().write(bytes);
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        try (var client = client(server)) {
            assertThatThrownBy(() -> client.call(request(), "QUERY"))
                    .isInstanceOf(HttpSupplierClient.Unavailable.class);
        } finally {
            server.stop(0);
        }
    }

    private HttpSupplierClient client(HttpServer server) {
        var settings = new FulfillmentProperties();
        settings.setApiToken("test-token");
        settings.setBaseUrl("http://127.0.0.1:" + server.getAddress().getPort());
        return new HttpSupplierClient(settings, JsonMapper.builder().build());
    }

    private SupplierProtocol.IssueRequest request() {
        return new SupplierProtocol.IssueRequest(UUID.randomUUID().toString(), "course", "subject");
    }
}
