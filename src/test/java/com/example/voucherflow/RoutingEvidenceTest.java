package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RoutingEvidenceTest {
    @Test
    void distinguishesReceiptAddressBackendAndDirectBypass(@TempDir Path dir) throws Exception {
        var routing = new RoutingEvidence("gateway", 8082, 8081, true, 8080);
        var request =
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:8080/api/campaigns/1/claim"))
                        .POST(HttpRequest.BodyPublishers.noBody())
                        .build();
        var event = new QueuedClaimLoadCheck.Event("queued", 0, 0);
        var headers = new HashMap<String, List<String>>();
        headers.put("x-vf-request-id", List.of("id1"));
        headers.put("x-vf-route", List.of("hot"));
        headers.put("x-vf-app-role", List.of("hot"));
        headers.put("x-vf-gateway-at", List.of("100"));
        headers.put("x-vf-app-at", List.of("101"));
        headers.put("x-vf-gateway-sequence", List.of("2"));
        headers.put("x-p0-new", List.of("0"));
        routing.record(event, request, HttpHeaders.of(headers, (k, v) -> true), 3, 9);
        routing.receipt("abc", "/hot/api/me/claims/abc", "/hot/api/me/claims/abc/wait");
        var sample =
                new QueuedClaimLoadCheck.Sample(
                        event, 1, 1, 2, 10, 202, true, "OK", null, null, null, null, 1, 1, 10);
        headers.put("x-vf-request-id", List.of("id2"));
        headers.put("x-vf-app-role", List.of("result"));
        var result =
                HttpRequest.newBuilder(
                                URI.create("http://127.0.0.1:8080/hot/api/me/claims/abc/wait"))
                        .GET()
                        .build();
        routing.record(null, result, HttpHeaders.of(headers, (k, v) -> true), 4, 8);
        var clock = new QueuedClaimLoadCheck.ClientClock(0, 10_000_000);
        var good =
                routing.finish(
                        dir.resolve("result.json"),
                        List.of(sample),
                        List.of(),
                        clock,
                        java.util.Map.of(),
                        java.util.Map.of(),
                        java.util.Map.of(),
                        0);
        assertThat(good)
                .containsEntry("backend", java.util.Map.of("hot", 1L, "result", 1L))
                .containsEntry("receiptUrlsChecked", 1L)
                .containsEntry("misrouted", 0L);
        for (String field :
                List.of(
                        "missingGateway",
                        "missingBackend",
                        "roleMismatch",
                        "socketMismatch",
                        "receiptUrlMismatch",
                        "duplicateId",
                        "missingId",
                        "bypassed")) assertThat(good).containsEntry(field, 0L);
        // Even matching route labels must not conceal a direct call to the hot API.
        var bypass =
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:8082/api/me/claims/abc"))
                        .GET()
                        .build();
        headers.remove("x-vf-app-at");
        headers.remove("x-vf-gateway-at");
        headers.put("x-vf-app-role", List.of("store"));
        routing.record(null, bypass, HttpHeaders.of(headers, (k, v) -> true), 4, 8);
        routing.receipt("abc", "/hot/api/me/claims/abc", "/hot/api/me/claims/other/wait");
        var bad =
                routing.finish(
                        dir.resolve("result.json"),
                        List.of(sample),
                        List.of(),
                        clock,
                        java.util.Map.of(),
                        java.util.Map.of(),
                        java.util.Map.of(),
                        30);
        for (String field :
                List.of(
                        "missingGateway",
                        "missingBackend",
                        "roleMismatch",
                        "resultRoleMismatch",
                        "receiptUrlMismatch",
                        "duplicateId",
                        "bypassed")) assertThat(bad).containsEntry(field, 1L);
    }

    @Test
    void socketOffsetsFollowThePlannedEventAndMissingMeasurementsStayBlank(@TempDir Path dir)
            throws Exception {
        var routing = new RoutingEvidence("gateway", 8082, 8081);
        var request =
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:8080/api/campaigns/1/claim"))
                        .POST(HttpRequest.BodyPublishers.noBody())
                        .build();
        var samples = new ArrayList<QueuedClaimLoadCheck.Sample>();
        for (int i = 0; i < 4; i++) {
            var event = new QueuedClaimLoadCheck.Event("queued", i, 0);
            samples.add(
                    new QueuedClaimLoadCheck.Sample(
                            event, i + 1, 1, 2, 10, 202, true, "OK", null, null, null, null, 1, 1,
                            10));
            if (i == 3) continue;
            var headers = new HashMap<String, List<String>>();
            headers.put("x-vf-route", List.of("hot"));
            headers.put("x-vf-request-id", List.of("id" + i));
            if (i < 2) {
                headers.put("x-p0-new", List.of(i == 0 ? "1" : "0"));
                headers.put("x-p0-socket-us", List.of("21"));
                if (i == 0) headers.put("x-p0-connect-us", List.of("33"));
                headers.put("x-p0-finish-us", List.of("67"));
                headers.put("x-p0-headers-us", List.of("501"));
            }
            routing.record(event, request, HttpHeaders.of(headers, (k, v) -> true), 3, 9);
        }
        var stats =
                routing.finish(
                        dir.resolve("result.json"),
                        samples,
                        List.of(),
                        new QueuedClaimLoadCheck.ClientClock(0, 10_000_000),
                        java.util.Map.of(1L, 3_000_000L, 2L, 4_000_000L),
                        java.util.Map.of(1L, 8_000_000L),
                        java.util.Map.of(1L, 2_000_000L),
                        30);
        assertThat(stats.get("missingId")).isEqualTo(1L);
        var lines = Files.readAllLines(dir.resolve("routing-timeline.csv"));
        assertThat(lines)
                .hasSize(5)
                .allSatisfy(line -> assertThat(line.split(",", -1)).hasSize(31));
        assertThat(lines.getFirst())
                .endsWith("firstQueryMs,firstQueryResponseMs,queryQueuedMs,claimIndex,plannedNew");
        assertThat(lines.get(1)).endsWith(",3,9,1,21,33,67,501,13,18,12,0,0");
        assertThat(lines.get(2)).endsWith(",3,9,0,21,,67,501,14,,,1,0");
        assertThat(lines.get(3)).endsWith(",3,9,,,,,,,,,2,0");
        assertThat(lines.get(4).split(",", -1)).containsOnlyOnce("missing");
        assertThat(lines.get(4)).endsWith(",,,,,,,,,,3,0");
    }
}
