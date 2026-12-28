package com.example.voucherflow;

import com.example.voucherflow.QueuedClaimLoadCheck.Account;
import com.example.voucherflow.QueuedClaimLoadCheck.Response;
import java.io.IOException;
import java.net.http.HttpHeaders;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * P4 routes both SQL producers through the same Nginx. Only scheduled SQL POSTs use the planned
 * pools.
 */
final class CapacityGateway {
    private final QueuedClaimLoadCheck driver;
    private final GatewayHttpTransport client;
    private final int newRate;
    private final Path report;
    private final Set<String> ids = ConcurrentHashMap.newKeySet();
    private final Map<String, LongAdder> roles = new ConcurrentHashMap<>();
    private final Map<Integer, LongAdder> fresh = new ConcurrentHashMap<>();
    private final LongAdder wrongRoute = new LongAdder(),
            wrongSocket = new LongAdder(),
            measured = new LongAdder();
    private String version;

    CapacityGateway(
            QueuedClaimLoadCheck driver, GatewayHttpTransport client, int newRate, Path report) {
        this.driver = driver;
        this.client = client;
        this.newRate = newRate;
        this.report = report;
    }

    void prepare() throws Exception {
        version = client.prepareClaims();
        if (!"22.14.0".equals(version)) throw new IOException("Unexpected P4 client runtime");
    }

    // Midpoints of equally spaced groups, including the 280/s recovery period.
    static boolean newSocket(int position, int rate, int fresh) {
        return ((position + 1) * fresh + rate / 2) / rate > (position * fresh + rate / 2) / rate;
    }

    Response send(
            int port,
            Account user,
            String path,
            String body,
            Map<String, String> headers,
            SqlCapacityExercise.Attempt claim)
            throws Exception {
        boolean result = path.endsWith("/wait?includeVoucher=true");
        boolean recovery = path.startsWith("/api/me/claims/by-campaign/");
        boolean hot = port == driver.hotPort() && !recovery;
        String route = recovery ? "recovery" : hot ? "hot" : "normal";
        String role = result ? "result" : hot ? "hot" : "store";
        var request = driver.request(port, user, hot ? "/hot" + path : path, body, headers);
        boolean expectedNew = claim != null && newSocket(claim.position, claim.rate, newRate);
        var reply =
                claim != null
                        ? client.sendClaim(request, expectedNew)
                        : client.send(request, result || recovery);
        long received = System.nanoTime();
        if (reply.status() == 0) throw new IOException("P4 gateway transport failed");
        var fields = reply.headers();
        recordRoute(fields, route, role);
        if (claim != null) {
            int second = (int) java.util.concurrent.TimeUnit.NANOSECONDS.toSeconds(claim.offset);
            if (!claim.flow.equals("soldout")) claim.hop = CapacityTimeline.capture(reply);
            measured.increment();
            long sequence = fields.firstValueAsLong("X-VF-Gateway-Sequence").orElse(0);
            long opened = fields.firstValueAsLong("x-p0-new").orElse(-1);
            if (sequence == 1) fresh.computeIfAbsent(second, k -> new LongAdder()).increment();
            if (opened != (expectedNew ? 1 : 0) || (expectedNew ? sequence != 1 : sequence <= 1))
                wrongSocket.increment();
        }
        return new Response(
                reply.status(),
                driver.json.readTree(reply.body()),
                fields.firstValueAsLong("Retry-After").orElse(1),
                received);
    }

    Path timeline() {
        return report.resolveSibling("capacity-ingress.csv");
    }

    private void recordRoute(HttpHeaders fields, String route, String role) {
        String id = fields.firstValue("X-VF-Request-Id").orElse("");
        if (id.isBlank()
                || !ids.add(id)
                || !route.equals(fields.firstValue("X-VF-Route").orElse(""))
                || !role.equals(fields.firstValue("X-VF-App-Role").orElse("")))
            wrongRoute.increment();
        roles.computeIfAbsent(route + "." + role, k -> new LongAdder()).increment();
    }

    Map<String, Object> evidence(int planned, int firstSecond, int seconds) {
        var sockets = new TreeMap<Integer, Long>();
        for (int i = firstSecond; i < firstSecond + seconds; i++)
            sockets.put(i, fresh.getOrDefault(i, new LongAdder()).sum());
        var counts = new TreeMap<String, Long>();
        roles.forEach((role, n) -> counts.put(role, n.sum()));
        return Map.of(
                "runtime",
                version,
                "preopened",
                256,
                "freshPerSecond",
                newRate,
                "freshByPlannedSecond",
                sockets,
                "measured",
                measured.sum(),
                "routes",
                counts,
                "routeOrIdErrors",
                wrongRoute.sum(),
                "connectionErrors",
                wrongSocket.sum(),
                "verified",
                measured.sum() == planned
                        && wrongSocket.sum() == 0
                        && wrongRoute.sum() == 0
                        && sockets.values().stream().allMatch(n -> n == newRate));
    }
}
