package com.example.voucherflow.identity;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.lettuce.core.RedisCommandTimeoutException;
import jakarta.servlet.ServletException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.session.web.http.SessionRepositoryFilter;
import tools.jackson.databind.ObjectMapper;

class RedisSessionFailureFilterTest {
    private final ObjectMapper json = new ObjectMapper();
    private final RedisSessionFailureFilter filter = new RedisSessionFailureFilter(json);
    private final MockHttpServletRequest request =
            new MockHttpServletRequest("POST", "/api/clerk/redemptions");
    private final MockHttpServletResponse response = new MockHttpServletResponse();

    @Test
    void replaceOnlyBufferedBytesAndNeverRepeatTheRedemption() throws Exception {
        var calls = new AtomicInteger();
        filter.doFilter(
                request,
                response,
                (req, res) -> {
                    req.setAttribute(SessionRepositoryFilter.SESSION_REPOSITORY_ATTR, new Object());
                    calls.incrementAndGet();
                    res.setContentLength(128);
                    res.getOutputStream().write('{');
                    throw new ServletException(
                            new QueryTimeoutException(
                                    "read", new RedisCommandTimeoutException("timeout")));
                });

        assertThat(calls.get()).isOne();
        assertThat(response.getStatus()).isEqualTo(503);
        assertThat(response.getHeader("Retry-After")).isEqualTo("1");
        assertThat(response.getContentLength()).isEqualTo(response.getContentAsByteArray().length);
        assertThat(json.readTree(response.getContentAsByteArray()).path("code").asString())
                .isEqualTo("SYSTEM_BUSY");
    }

    @Test
    void neverAppendAnErrorToCommittedJson() throws Exception {
        request.setAttribute(SessionRepositoryFilter.SESSION_REPOSITORY_ATTR, new Object());
        response.getOutputStream().write('{');
        response.flushBuffer();
        var lost = new RedisConnectionFailureException("test");
        assertThatThrownBy(
                        () ->
                                filter.doFilter(
                                        request,
                                        response,
                                        (req, res) -> {
                                            throw lost;
                                        }))
                .isSameAs(lost);
        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(response.getContentAsString()).isEqualTo("{");
    }

    @Test
    void leaveOtherFailuresAndAuthorizationStatusAlone() throws Exception {
        var lost = new RedisConnectionFailureException("before Spring Session");
        assertThatThrownBy(
                        () ->
                                filter.doFilter(
                                        request,
                                        response,
                                        (req, res) -> {
                                            throw lost;
                                        }))
                .isSameAs(lost);
        request.setAttribute(SessionRepositoryFilter.SESSION_REPOSITORY_ATTR, new Object());
        var sql = new QueryTimeoutException("SQL");
        assertThatThrownBy(
                        () ->
                                filter.doFilter(
                                        request,
                                        response,
                                        (req, res) -> {
                                            throw sql;
                                        }))
                .isSameAs(sql);
        filter.doFilter(request, response, (req, res) -> response.setStatus(403));
        assertThat(response.getStatus()).isEqualTo(403);
        assertThat(response.getContentAsByteArray()).isEmpty();
    }
}
