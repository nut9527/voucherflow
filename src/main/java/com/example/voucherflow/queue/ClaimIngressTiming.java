package com.example.voucherflow.queue;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Arrays;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/** 仅在启动入口诊断时采集请求各阶段，同主机压测可按活动、用户对齐客户端时刻。 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 1)
public class ClaimIngressTiming extends OncePerRequestFilter {
    public enum Stage {
        FILTER, CONTROLLER, MODE_READY, ADMITTED, DETAIL_READY,
        RESERVE_START, RESERVED, BROKER_ACK, CONFIRMED, RESPONSE, INBOX_START, INBOX_COMMITTED
    }

    private static final Logger log = LoggerFactory.getLogger("vf.load.claimIngress");
    private static final ThreadLocal<Sample> active = new ThreadLocal<>();

    private static final class Sample {
        long campaign;
        long user;
        final long[] times = new long[Stage.values().length];
    }

    public static void mark(Stage stage) {
        if (!log.isDebugEnabled()) return;
        var sample = active.get();
        if (sample != null) sample.times[stage.ordinal()] = System.currentTimeMillis();
    }

    public static void identify(long campaign, long user) {
        if (!log.isDebugEnabled()) return;
        var sample = active.get();
        if (sample != null) {
            sample.campaign = campaign;
            sample.user = user;
        }
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        if (!log.isDebugEnabled() || !"POST".equals(request.getMethod())) return true;
        String path = request.getRequestURI();
        return !path.endsWith("/claim") || !path.contains("/api/campaigns/");
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        var sample = new Sample();
        active.set(sample);
        try {
            mark(Stage.FILTER);
            chain.doFilter(request, response);
        } finally {
            active.remove();
            sample.times[Stage.RESPONSE.ordinal()] = System.currentTimeMillis();
            if (sample.user != 0) log.debug("VF_CLAIM_ROUTE {} {} {} {}", sample.campaign, sample.user,
                    response.getStatus(), Arrays.toString(sample.times));
        }
    }
}
