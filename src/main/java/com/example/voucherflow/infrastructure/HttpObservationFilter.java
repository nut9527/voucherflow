package com.example.voucherflow.infrastructure;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import jakarta.servlet.AsyncEvent;
import jakarta.servlet.AsyncListener;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.security.web.util.OnCommittedResponseWrapper;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/** The gateway headers are diagnostic hints only. Never use them for authorization or routing. */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 2)
final class HttpObservationFilter extends OncePerRequestFilter {
    private static final Logger log = LoggerFactory.getLogger("vf.http");
    private final MeterRegistry registry;
    private final String role;
    private final Counter storeCapacityErrors;

    @Value("${voucherflow.load.verify-flow:false}")
    private boolean diagnosticTimings;

    private final ConcurrentHashMap<Key, Meters> meters = new ConcurrentHashMap<>();

    HttpObservationFilter(
            MeterRegistry registry, @Value("${voucherflow.runtime.role:store}") String role) {
        this.registry = registry;
        storeCapacityErrors = registry.counter("vf.store.capacity.errors");
        this.role =
                switch (role) {
                    case "store", "hot", "result", "worker" -> role;
                    default -> "unknown";
                };
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return !request.getRequestURI().startsWith(request.getContextPath() + "/api/");
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        var sample = new Sample(request, response);
        var output =
                sample.route.equals("direct") && !diagnosticTimings
                        ? response
                        : new OnCommittedResponseWrapper(response) {
                            @Override
                            protected void onResponseCommitted() {
                                sample.setTimings();
                            }
                        };
        HttpObservation.enter(sample.trace);
        try {
            chain.doFilter(request, output);
        } catch (IOException | ServletException | RuntimeException | Error ex) {
            sample.failed = true;
            throw ex;
        } finally {
            HttpObservation.leave();
            if (output != response && !output.isCommitted()) sample.setTimings();
            if (request.isAsyncStarted()) {
                // A deferred wait includes the time spent off the servlet thread.
                try {
                    request.getAsyncContext().addListener(sample);
                } catch (IllegalStateException completed) {
                    sample.finish();
                }
            } else {
                sample.finish();
            }
        }
    }

    private record Key(String route, String channel, String operation) {}

    private final class Meters {
        final Timer requests;
        final Counter failures;
        final AtomicLong lastWarning = new AtomicLong();

        Meters(Key key) {
            Tags tags =
                    Tags.of(
                            "entry",
                            key.route.equals("direct") ? "direct" : "gateway",
                            "route",
                            key.route,
                            "role",
                            role,
                            "channel",
                            key.channel,
                            "operation",
                            key.operation);
            requests =
                    Timer.builder("vf.http.requests")
                            .tags(tags)
                            .publishPercentiles(.95, .99)
                            .register(registry);
            failures = registry.counter("vf.http.failures", tags);
        }
    }

    private final class Sample implements AsyncListener {
        final long start = System.nanoTime();
        final long receivedAt = System.currentTimeMillis();
        final HttpObservation.Trace trace = new HttpObservation.Trace();
        final HttpServletResponse response;
        final String route, operation;
        final UUID id;
        final long gatewayAt;
        volatile boolean failed;

        Sample(HttpServletRequest request, HttpServletResponse response) {
            this.response = response;
            String path = request.getRequestURI();
            operation = operation(path);
            UUID incoming = requestId(request.getHeader("X-VF-Request-Id"));
            String hint = request.getHeader("X-VF-Route");
            route =
                    incoming != null
                                    && ("hot".equals(hint)
                                            || "normal".equals(hint)
                                            || "recovery".equals(hint))
                            ? hint
                            : "direct";
            boolean direct = route.equals("direct");
            id = direct ? UUID.randomUUID() : incoming;
            gatewayAt = direct ? -1 : timestamp(request.getHeader("X-VF-Gateway-At"));
            trace.channel =
                    switch (direct ? null : request.getHeader("X-VF-Channel")) {
                        case "sql" -> "sql";
                        case "broker" -> "broker";
                        case "direct" -> "direct";
                        case "other" -> "other";
                        case null, default ->
                                switch (operation) {
                                    case "claim", "status", "wait" -> "unknown";
                                    default -> "other";
                                };
                    };
            response.setHeader("X-VF-Request-Id", id.toString());
            if (diagnosticTimings) response.setHeader("X-VF-App-Role", role);
            if (!direct || diagnosticTimings)
                response.setHeader("X-VF-App-At", Long.toString(receivedAt));
        }

        void setTimings() {
            if (diagnosticTimings && trace.admitted != 0) {
                response.setHeader(
                        "X-VF-Admission-Us",
                        micros(trace.modeReady - start)
                                + ","
                                + micros(trace.admitted - trace.modeReady)
                                + ","
                                + micros(System.nanoTime() - trace.admitted));
            }
            response.setHeader(
                    "X-VF-App-Timing",
                    micros(trace.session)
                            + ","
                            + micros(trace.permit)
                            + ","
                            + micros(trace.borrow)
                            + ","
                            + micros(trace.commit));
        }

        void finish() {
            long elapsed = System.nanoTime() - start;
            int status = response.getStatus();
            var key = new Key(route, trace.channel, operation);
            Meters m = meters.computeIfAbsent(key, Meters::new);
            m.requests.record(elapsed, TimeUnit.NANOSECONDS);
            if (status >= 400 || failed) m.failures.increment();
            if ((status == 429 || status >= 500 || failed)
                    && (operation.equals("redeem")
                            || operation.equals("read")
                            || (operation.equals("claim") && "direct".equals(trace.channel)))) {
                storeCapacityErrors.increment();
            }
            boolean slow =
                    elapsed > TimeUnit.MILLISECONDS.toNanos(operation.equals("wait") ? 2000 : 500);
            if (!log.isDebugEnabled()) {
                if (!slow && status < 400 && !failed) return;
                long previous = m.lastWarning.get();
                if (receivedAt - previous < 1000
                        || !m.lastWarning.compareAndSet(previous, receivedAt)) return;
            }
            (log.isDebugEnabled() ? log.atDebug() : log.atWarn())
                    .log(
                            "VF_HTTP id={} role={} route={} channel={} operation={} status={} failed={} gatewayAt={} appAt={}"
                                    + " durationUs={} sessionUs={} permitUs={} borrowUs={} commitUs={}",
                            id,
                            role,
                            route,
                            trace.channel,
                            operation,
                            status,
                            failed || status >= 400,
                            gatewayAt,
                            receivedAt,
                            micros(elapsed),
                            micros(trace.session),
                            micros(trace.permit),
                            micros(trace.borrow),
                            micros(trace.commit));
        }

        @Override
        public void onComplete(AsyncEvent event) {
            finish();
        }

        @Override
        public void onError(AsyncEvent event) {
            failed = true;
        }

        @Override
        public void onTimeout(AsyncEvent event) {
            failed = true;
        }

        @Override
        public void onStartAsync(AsyncEvent event) {
            event.getAsyncContext().addListener(this);
        }
    }

    private static String operation(String path) {
        if (path.endsWith("/claim")) return "claim";
        if (path.contains("/api/me/claims/")) return path.endsWith("/wait") ? "wait" : "status";
        if (path.endsWith("/redeem") || path.endsWith("/api/clerk/redemptions")) return "redeem";
        if (path.contains("/api/me/vouchers")) return "read";
        return "other";
    }

    private static UUID requestId(String value) {
        if (value == null || value.length() != 36) return null;
        try {
            return UUID.fromString(value);
        } catch (IllegalArgumentException invalid) {
            return null;
        }
    }

    private static long timestamp(String value) {
        if (value == null || value.length() != 13) return -1;
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException invalid) {
            return -1;
        }
    }

    private static long micros(long nanos) {
        return nanos < 0 ? -1 : TimeUnit.NANOSECONDS.toMicros(nanos);
    }
}
