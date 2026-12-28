package com.example.voucherflow.identity;

import com.example.voucherflow.infrastructure.HttpObservation;
import com.example.voucherflow.queue.ClaimIngressTiming;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.Ordered;
import org.springframework.session.web.http.SessionRepositoryFilter;
import org.springframework.web.filter.OncePerRequestFilter;

/** 范围仅覆盖一次 Servlet 派发，异步恢复时重新读取并检查会话。 */
public final class InboxSession extends OncePerRequestFilter implements Ordered {
    private static final int CLAIM_WAIT_MS = 200;
    private static final long QUEUED_NANOS = TimeUnit.MILLISECONDS.toNanos(CLAIM_WAIT_MS / 4);
    private static final ThreadLocal<Request> active = new ThreadLocal<>();

    @Value("${voucherflow.redis-session-request-reuse:false}")
    boolean requestReuse;

    @Value("${voucherflow.sql-admission.feedback-policy:legacy}")
    String feedbackPolicy;

    @Value("${voucherflow.runtime.role:store}")
    String role;

    private Semaphore claims;
    private Counter saturated;
    private Counter earlyPressure;
    private Counter severePressure;
    private int claimLimit;

    void limitClaims(int limit, MeterRegistry meters) {
        if (limit == 0) return;
        if (limit < 0) throw new IllegalArgumentException("Invalid claim concurrency");
        claims = new Semaphore(limit, true);
        claimLimit = limit;
        saturated = meters.counter("vf.claim.ingress.saturated");
        earlyPressure = meters.counter("vf.claim.ingress.early");
        severePressure = meters.counter("vf.claim.ingress.severe");
        meters.gauge("vf.claim.ingress.active", claims, s -> limit - s.availablePermits());
        meters.gauge("vf.claim.ingress.waiting", claims, Semaphore::getQueueLength);
    }

    private static final class Request {
        final HttpServletResponse response;
        final boolean reuse;
        final boolean claim;
        boolean saturated;
        boolean initialReadRetry;
        int pressure;
        AccessTimeSessionRepository.Tracked session;
        AccessTimeSessionRepository.Tracked saved;
        AccessTimeSessionRepository<?> repository;

        Request(HttpServletResponse response, boolean reuse, boolean claim) {
            this.response = response;
            this.reuse = reuse;
            this.claim = claim;
        }

        boolean savedReadOnly() {
            if (!reuse || saved == null || session == null || !response.isCommitted()) return false;
            int status = response.getStatus();
            if (claim
                    ? status != 201 && status != 202 && status != 409 && status != 429
                    : status != 200) return false;
            return saved.readOnly() && session.readOnly() && saved.getId().equals(session.getId());
        }
    }

    @Override
    public int getOrder() {
        return SessionRepositoryFilter.DEFAULT_ORDER - 1;
    }

    @Override
    protected boolean shouldNotFilterAsyncDispatch() {
        return !requestReuse;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI();
        if ("POST".equals(request.getMethod())) {
            if (isAsyncDispatch(request)) return true;
            return !path.endsWith("/claim")
                    && !(requestReuse
                            && path.equals(request.getContextPath() + "/api/clerk/redemptions"));
        }
        if (!requestReuse || !"GET".equals(request.getMethod())) return true;
        String me = request.getContextPath() + "/api/me/";
        return !path.startsWith(me + "vouchers/")
                && !(path.startsWith(me + "claims/") && path.endsWith("/wait"));
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws IOException, ServletException {
        // A redemption can reuse its own completed save, but never queues behind hot claims.
        boolean claim = "POST".equals(req.getMethod()) && req.getRequestURI().endsWith("/claim");
        var request = new Request(res, requestReuse, claim);
        request.initialReadRetry = requestReuse && "store".equals(role) && !isAsyncDispatch(req);
        // Park virtual threads before Redis session work. A late POST may still recover its
        // receipt.
        boolean limited = claims != null && request.claim;
        boolean acquired = false;
        if (limited) {
            var trace = HttpObservation.current();
            long before = System.nanoTime();
            try {
                acquired = claims.tryAcquire(CLAIM_WAIT_MS, TimeUnit.MILLISECONDS);
                long waited = System.nanoTime() - before;
                if (trace != null) trace.permit(waited);
                // A full wait takes the receipt-only path. Earlier pressure is a hint to the shared
                // fair-share check, so a quiet campaign is not rejected behind busier campaigns.
                if (!acquired) {
                    saturated.increment();
                    request.saturated = true;
                } else if ("balanced".equalsIgnoreCase(feedbackPolicy)) {
                    request.pressure = pressureLevel(claims.availablePermits(), claimLimit, waited);
                    if (request.pressure != 0) earlyPressure.increment();
                    if (request.pressure == 2) severePressure.increment();
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new ServletException(interrupted);
            }
        }
        active.set(request);
        try {
            chain.doFilter(req, res);
        } finally {
            active.remove();
            if (acquired) claims.release();
        }
    }

    // Concurrency alone measures work in flight. Only escalate while the gate is still busy
    // and this request actually consumed a quarter of its wait budget.
    static int pressureLevel(int free, int limit, long waitedNanos) {
        if (2L * free >= limit) return 0;
        return 4L * free < limit && waitedNanos >= QUEUED_NANOS ? 2 : 1;
    }

    public static boolean saturated() {
        var request = active.get();
        return request != null && request.saturated;
    }

    public static int pressure() {
        var request = active.get();
        return request == null ? 0 : request.pressure;
    }

    static boolean takeInitialReadRetry() {
        var request = active.get();
        if (request == null
                || !request.initialReadRetry
                || request.repository != null
                || request.response.isCommitted()) return false;
        request.initialReadRetry = false;
        return true;
    }

    static void bind(
            AccessTimeSessionRepository.Tracked session,
            AccessTimeSessionRepository<?> repository) {
        var request = active.get();
        if (request == null) return;
        if (session == null
                || request.repository != repository
                || (request.saved != null && !request.saved.getId().equals(session.getId()))) {
            request.saved = null;
        }
        request.session = session;
        request.repository = repository;
    }

    static void saved(AccessTimeSessionRepository.Tracked session) {
        var request = active.get();
        if (request != null && request.reuse && !request.response.isCommitted())
            request.saved = session;
    }

    static boolean alreadySaved(AccessTimeSessionRepository.Tracked session) {
        var request = active.get();
        return request != null && request.saved == session && request.savedReadOnly();
    }

    public static void renewBeforeAdmission() {
        var request = active.get();
        if (request == null || request.session == null) return;
        long start = System.nanoTime();
        try {
            request.repository.renewForInbox(request.session);
        } finally {
            ClaimIngressTiming.renewal(start, System.nanoTime());
        }
    }

    // 首次提交清空了 Spring Session 的 requestedSession 缓存，finally 会再次解析 Cookie。
    static AccessTimeSessionRepository.Tracked afterFlush(String id) {
        var request = active.get();
        if (request == null || !request.response.isCommitted()) return null;
        var session = request.session;
        if (session == null || !id.equals(session.getId())) return null;
        int status = request.response.getStatus();
        if (request.claim
                && session.readOnlyAfterRenewal()
                && (status == 202 || request.reuse && (status == 409 || status == 429)))
            return session;
        return request.savedReadOnly() ? session : null;
    }
}
