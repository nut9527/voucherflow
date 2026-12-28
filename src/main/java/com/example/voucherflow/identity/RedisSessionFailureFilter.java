package com.example.voucherflow.identity;

import com.example.voucherflow.common.ApiResponse;
import com.example.voucherflow.common.ErrorCode;
import io.lettuce.core.RedisCommandTimeoutException;
import io.lettuce.core.RedisConnectionException;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.annotation.Order;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.session.web.http.SessionRepositoryFilter;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import tools.jackson.databind.ObjectMapper;

/** Spring Session 在 MVC 之外读取或提交会话，Redis 故障不能交给 /error 再次鉴权。 */
@Component
@ConditionalOnProperty(name = "voucherflow.session-store", havingValue = "redis")
@Order(SessionRepositoryFilter.DEFAULT_ORDER - 2)
final class RedisSessionFailureFilter extends OncePerRequestFilter {
    private final ObjectMapper json;

    RedisSessionFailureFilter(ObjectMapper json) {
        this.json = json;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return !request.getRequestURI().startsWith(request.getContextPath() + "/api/");
    }

    @Override
    protected boolean shouldNotFilterAsyncDispatch() {
        return false;
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        try {
            chain.doFilter(request, response);
        } catch (RuntimeException | ServletException ex) {
            if (response.isCommitted()
                    || request.getAttribute(SessionRepositoryFilter.SESSION_REPOSITORY_ATTR) == null
                    || !redisUnavailable(ex)) {
                throw ex;
            }
            // 提交会话时业务可能已经完成。仅替换尚未送出的正文，不重放请求。
            LoggerFactory.getLogger(RedisSessionFailureFilter.class).warn("VF_REDIS_UNAVAILABLE");
            var code = ErrorCode.SYSTEM_BUSY;
            byte[] body =
                    json.writeValueAsBytes(ApiResponse.error(code.name(), code.defaultMessage()));
            response.resetBuffer();
            response.setStatus(code.httpStatus().value());
            response.setHeader("Retry-After", "1");
            response.setHeader("Cache-Control", "no-store");
            response.setContentType("application/json");
            response.setCharacterEncoding(StandardCharsets.UTF_8.name());
            response.setContentLength(body.length);
            response.getOutputStream().write(body);
        }
    }

    private static boolean redisUnavailable(Throwable failure) {
        for (int depth = 0; depth < 8 && failure != null; depth++, failure = failure.getCause()) {
            if (failure instanceof RedisConnectionFailureException
                    || failure instanceof RedisConnectionException
                    || failure instanceof RedisCommandTimeoutException) return true;
        }
        return false;
    }
}
