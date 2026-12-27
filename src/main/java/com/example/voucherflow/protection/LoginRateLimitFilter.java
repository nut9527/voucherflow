package com.example.voucherflow.protection;

import com.example.voucherflow.identity.LoginPrincipal;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.springframework.web.filter.OncePerRequestFilter;
import tools.jackson.databind.ObjectMapper;

/** 同一出口共享总额度，并独立限制其中各账号的登录次数。 */
public class LoginRateLimitFilter extends OncePerRequestFilter {
    private final RateLimitProperties config;
    private final RedisRateLimiter limiter;
    private final ObjectMapper json;

    public LoginRateLimitFilter(
            RateLimitProperties config, RedisRateLimiter limiter, ObjectMapper json) {
        this.config = config;
        this.limiter = limiter;
        this.json = json;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return !config.enabled()
                || !"POST".equals(request.getMethod())
                || !"/api/auth/login".equals(request.getServletPath());
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        try {
            limiter.acquireLogin(
                    request.getRemoteAddr(),
                    LoginPrincipal.normalizeUsername(request.getParameter("username")),
                    config);
        } catch (AdmissionException ex) {
            // 此处尚未进入控制器，直接写出与接口层一致的 JSON 错误响应。
            response.setStatus(ex.status());
            response.setHeader("Retry-After", Long.toString(ex.retryAfterSeconds()));
            response.setContentType("application/json");
            response.setCharacterEncoding(StandardCharsets.UTF_8.name());
            json.writeValue(response.getOutputStream(), ex.response());
            return;
        }
        chain.doFilter(request, response);
    }
}
