package com.example.voucherflow;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpRequest;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class GatewayHttpTransportTest {
    @Test
    void storeFailuresKeepHttpStatusWithoutRecordingResponseBodies() {
        var json = new tools.jackson.databind.ObjectMapper();
        for (String body : java.util.List.of("", "<html>error</html>", "{", "null")) {
            var reply = new GatewayHttpTransport.Reply(1, 2, 504, null, body.getBytes(UTF_8));
            assertThat(reply.status()).isEqualTo(504);
            assertThat(reply.storeBody(json).toString()).isEqualTo("{\"code\":\"INVALID_BODY\"}");
        }
        var reply =
                new GatewayHttpTransport.Reply(
                        1, 2, 503, null, "{\"code\":\"SYSTEM_BUSY\"}".getBytes(UTF_8));
        assertThat(reply.storeBody(json).path("code").asString()).isEqualTo("SYSTEM_BUSY");
    }

    @Test
    void hostPeerCorrelatesConcurrentRequestsAndExitsOnEof(@TempDir Path directory)
            throws Exception {
        // Exercise ProcessBuilder arguments with a classpath containing spaces, including on
        // Windows.
        var probeDirectory = Files.createDirectory(directory.resolve("gateway peer"));
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var waiting = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        String waitPath = "/hot/api/me/claims/1/wait?includeVoucher=true&hint=a%2Bb";
        String redemption = "{\"code\":\"测试码-42\"}";
        server.createContext(
                "/",
                exchange -> {
                    try (exchange) {
                        String path = exchange.getRequestURI().toString();
                        String body = new String(exchange.getRequestBody().readAllBytes(), UTF_8);
                        var headers = exchange.getRequestHeaders();
                        if (!"SESSION=fixture".equals(headers.getFirst("Cookie"))) {
                            reply(exchange, 401, "no session");
                        } else if ("GET".equals(exchange.getRequestMethod())
                                && path.equals(waitPath)) {
                            waiting.countDown();
                            try {
                                if (!release.await(10, TimeUnit.SECONDS))
                                    throw new IOException("Blocked result request");
                            } catch (InterruptedException ex) {
                                Thread.currentThread().interrupt();
                                throw new IOException(ex);
                            }
                            reply(exchange, 200, "本人券");
                        } else if (!"POST".equals(exchange.getRequestMethod())
                                || !"fixture".equals(headers.getFirst("X-CSRF-TOKEN"))) {
                            reply(exchange, 403, "missing CSRF");
                        } else if (path.equals("/api/campaigns/1/claim") && body.isEmpty()) {
                            reply(exchange, 202, "accepted");
                        } else if (path.equals("/api/clerk/redemptions")
                                && body.equals(redemption)) {
                            reply(exchange, 200, "redeemed");
                        } else {
                            reply(exchange, 400, "invalid request");
                        }
                    }
                });
        try (var probes = QueuedWorkerDiagnostics.prepare(probeDirectory);
                var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            server.setExecutor(threads);
            server.start();
            int port = server.getAddress().getPort();
            String base = "http://127.0.0.1:" + port;
            var get = request(base + waitPath, null);
            var peer = GatewayHttpTransport.start("host", probes.probeJar(), "", "", port);
            try (peer) {
                long before = System.currentTimeMillis();
                var delayed = threads.submit(() -> peer.send(get, true));
                try {
                    assertThat(waiting.await(5, TimeUnit.SECONDS)).isTrue();
                    var claim = peer.send(request(base + "/api/campaigns/1/claim", ""), false);
                    verify(claim, before, 202, "accepted");
                    var redeem =
                            peer.send(request(base + "/api/clerk/redemptions", redemption), false);
                    verify(redeem, before, 200, "redeemed");
                    assertThat(delayed.isDone()).isFalse();
                } finally {
                    release.countDown();
                }
                verify(delayed.get(5, TimeUnit.SECONDS), before, 200, "本人券");
                server.stop(0);
                var disconnected = peer.send(get, true);
                assertThat(disconnected.status()).isZero();
                assertThat(disconnected.sent()).isGreaterThanOrEqualTo(before);
                assertThat(disconnected.received()).isGreaterThanOrEqualTo(disconnected.sent());
            }
            assertThatThrownBy(() -> peer.send(get, true)).isInstanceOf(IOException.class);
        } finally {
            server.stop(0);
        }
    }

    private static HttpRequest request(String url, String body) {
        var builder = HttpRequest.newBuilder(URI.create(url)).header("Cookie", "SESSION=fixture");
        if (body != null)
            builder.header("X-CSRF-TOKEN", "fixture")
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body));
        return builder.build();
    }

    private static void reply(HttpExchange exchange, int status, String content)
            throws IOException {
        var headers = exchange.getResponseHeaders();
        headers.add("X-VF-Route", "hot");
        headers.add("X-VF-App-Timing", "14,9,27,350");
        headers.add("Retry-After", "2");
        headers.add("Set-Cookie", "SESSION=fixture");
        headers.add("X-Claim-Ticket", "fixture");
        headers.add("X-CSRF-TOKEN", "fixture");
        byte[] bytes = content.getBytes(UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private static void verify(
            GatewayHttpTransport.Reply reply, long before, int status, String content) {
        assertThat(reply.status()).isEqualTo(status);
        assertThat(new String(reply.body(), UTF_8)).isEqualTo(content);
        assertThat(reply.sent()).isBetween(before, System.currentTimeMillis());
        assertThat(reply.received()).isBetween(reply.sent(), System.currentTimeMillis());
        assertThat(reply.headers().map()).hasSize(3);
        assertThat(reply.headers().firstValue("X-VF-Route")).contains("hot");
        assertThat(reply.headers().firstValue("X-VF-App-Timing")).contains("14,9,27,350");
        assertThat(reply.headers().firstValue("Retry-After")).contains("2");
    }
}
