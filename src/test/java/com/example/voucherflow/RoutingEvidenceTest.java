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
    void socketOffsetsFollowThePlannedEventAndMissingMeasurementsStayBlank(@TempDir Path dir) throws Exception {
        var routing = new RoutingEvidence("gateway", 8082, 8081);
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:8080/api/campaigns/1/claim"))
                .POST(HttpRequest.BodyPublishers.noBody()).build();
        var samples = new ArrayList<QueuedClaimLoadCheck.Sample>();
        for (int i = 0; i < 4; i++) {
            var event = new QueuedClaimLoadCheck.Event("queued", i, 0);
            samples.add(new QueuedClaimLoadCheck.Sample(event, i + 1, 1, 2, 10, 202, true, "OK",
                    null, null, null, null, 1, 1, 10));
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
        var stats = routing.finish(dir.resolve("result.json"), samples, List.of(),
                new QueuedClaimLoadCheck.ClientClock(0, 10_000_000),
                java.util.Map.of(1L, 3_000_000L, 2L, 4_000_000L), java.util.Map.of(1L, 8_000_000L),
                java.util.Map.of(1L, 2_000_000L), 30);
        assertThat(stats.get("missingId")).isEqualTo(1);
        var lines = Files.readAllLines(dir.resolve("routing-timeline.csv"));
        assertThat(lines).hasSize(5).allSatisfy(line -> assertThat(line.split(",", -1)).hasSize(31));
        assertThat(lines.getFirst()).endsWith("firstQueryMs,firstQueryResponseMs,queryQueuedMs,claimIndex,plannedNew");
        assertThat(lines.get(1)).endsWith(",3,9,1,21,33,67,501,13,18,12,0,0");
        assertThat(lines.get(2)).endsWith(",3,9,0,21,,67,501,14,,,1,0");
        assertThat(lines.get(3)).endsWith(",3,9,,,,,,,,,2,0");
        assertThat(lines.get(4).split(",", -1)).containsOnlyOnce("missing");
        assertThat(lines.get(4)).endsWith(",,,,,,,,,,3,0");
    }
}
